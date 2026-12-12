# 0004: 多人多 Agent 协作空间（群聊）架构、单员细粒度权限与隐私隔离方案

**状态**：已定稿（待按 P0 → P1 分阶段实施）
**需求基线**：`RezaFeng/AIP#30`（多人多 Agent 协作群聊、单员细粒度权限与群自动任务）
**技术基线**：Y-Point API v2（Pydantic AI 2.81、`pydantic-ai-harness` 0.81、`@ag-ui/core` 1.0、单库 ACID `RunStepSnapshot`、纯 S3 对象存储）

---

## 1. 背景与选型原则

面向政企跨专业协同场景，平台需要支持「真人群聊 + 多 Agent 并发协作 + 单员细粒度凭据权限 + 群文件版本演进 + 群自动任务全状态播报」的协作空间能力。

架构设计严格遵循**零新造轮子、零新增外部第三方依赖、单库单一真相源（SSOT）**原则：

- **不引入外部 IM 服务端或外部权限引擎**（如 Matrix / Mattermost / Centrifugo / Casbin / OpenFGA）：避免在主业务库之外维护独立的账号、房间、文件与权限同步状态，杜绝与 `RunStepSnapshot`、`RunInterrupt` 及 HttpOnly Cookie 会话的双写撕裂，并保留关系型数据库游标分页所需的 SQL 级批量权限过滤能力。
- **直接复用 Y-Point 现有五大核心底座**：
  1. **空间统一实时流**：直接复用 `app/services/runs/streaming/bus.py` 的 `_RedisStreamHub` + `LiveStreamSubscription`（每 API 进程 O(1) 条 Redis Pub/Sub 连接 + Redis Stream 游标 + 无 Redis 内存自动降级）。空间流键 `ypoint:space_stream:{space_id}` 仅广播轻量 `{seq}` 或事件类型唤醒信号，**不在共享 Redis 流缓存任何消息或结果明文**；各成员 SSE 连接按自身 `actor.id` 从数据库增量拉取并过滤，同时复用 `app/services/runs/streaming/sse.py` 的 `verify_auth_session`（30 秒周期 DB 鉴权与空间有效成员资格复核 + 内存 JWT 过期即断，成员被移出空间即时断流）。
  2. **单任务执行与独立标签页协议**：群内每次唤醒 Agent 均创建标准 `AgentRun`，复用 `app/services/worker/queue.py`（`FOR UPDATE SKIP LOCKED` 公平选槽）与 `app/services/harness/engine.py`（Pydantic AI `Agent.iter()`、`TieredCompaction`、`DetectLoops`、`RunStepSnapshot`）。右侧单任务独立标签页直接复用现成 `GET /api/v2/runs/{run_id}`、`GET /api/v2/runs/{run_id}/stream`（标准 AG-UI 1.0 事件帧）、`POST /api/v2/runs/{run_id}/steer` 与 `POST /api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve`。
  3. **结构化触发与多 Agent 协作编排**：人类发言以请求体结构化 `mention_agent_ids` / `mention_user_ids` 为唯一唤醒真相源，不在后端手写 Markdown 正则解析自由文本 `@`，且**禁止群聊文本级 AI 互 `@`**。单条消息支持 `@` 多个 Agent 并行入队；当被 `@` 的 Agent 具备 `subagent_delegation` 内置能力时，直接复用 `app/services/sessions/delegation.py` 的 `delegate_to_agent`、`await_subagents`、`send_message_to_subagent`、`cancel_subagent`，将可委派名册收敛为**当前空间已启用的其他 Agent**，且子运行严格按目标 Agent 在本空间配置的 `credential_mode` 快照工具权限。
  4. **MCP 凭据借用与写操作审批**：直接复用 `app/services/mcp/bindings.py` 与 `app/services/mcp/policy.py` 的 `McpConnectionShare`、`can_borrow_connection_credentials`、`RunMcpTool` 快照与纯 DB `RunInterrupt` 审批流，不新增每用户连接器凭据子表。
  5. **群自动任务调度（P1）**：直接复用 `app/services/automations/dispatcher.py` 的集群 Leader 定时扫表、Inbound Webhook 验签与 `Automation.standing_grants`（`ApprovalPolicyStore`），仅通过 `app/services/runs/hooks.py` 状态与中断监听钩子同步投递群播报卡片。

---

## 2. 核心架构决策

### 2.1 按任务独立 `thread_id` + 过滤后的群公共上下文注入

放弃「同群同 Agent 共享唯一一条 `AgentSession` 检查点磁带」方案，原因在于两类结构性隐患：

1. **跨人隐私串味泄漏**：在 `trigger_user` 模式下，发起人 A 触发 Agent 调用个人权限工具获得的原始 `ToolReturnPart` 会固化进 `RunStepSnapshot.messages_json`。即便消息表过滤了 `private_to_trigger`，下一轮成员 B `@` 同一 Agent 时若复用同一检查点磁带，模型仍可直接读取 A 的原始工具返回并间接外泄。
2. **待审批队头死锁**：若成员 A 的任务停在 `waiting_approval` 挂起态，受 `uq_yp_agent_run_active_thread_id` 唯一约束及 `DeferredToolRequests` 挂起检查点限制，同一 `thread_id` 无法继续推进，全群其他成员 `@` 该 Agent 均会被阻塞。

**定稿方案**：

- **默认按任务独立线程**：在群主时间线每次新 `@Agent`（未指向既有 Agent 任务回复），均分配独立任务 `thread_id` 与默认 `isolated` 隔离沙箱工作区（支持 `isolated` / `readonly`），确保不同成员同时 `@` 同一 Agent 时真并发执行、审批互不阻塞、工作区与检查点零串味。
- **群上下文滑窗注入**：注册空间级 `RunContextProvider`（经 `build_untrusted_context_message` 注入），向每次空间运行提供空间 `context_prompt` 与近期群消息时间线滑窗；过滤规则严格限定为 `visibility = 'space_public'` 或 `visibility = 'private_to_trigger' AND visible_to_user_id = run.triggered_by_user_id`。
- **同任务显式续聊**：仅当用户在群聊中通过 `reply_to_seq` 引用某条已完成 Agent 回复并 `@` 同一 Agent，或在右侧该任务独立标签页内直接追问时，才复用原任务的 `thread_id`；若原任务为 `private_to_trigger`，仅原 `triggered_by_user_id` 本人允许续接。

### 2.2 Agent 轻量公开可见性与单员双模凭据

- **Agent 轻量可见性**：为 `AgentConfig` 新增 `visibility`（`private | public`，默认 `private`）。空间 `owner` / `admin` 可将自己创建的或平台已启用且设为 `public` 的专职 Agent 拉入协作空间（登记于 `yp_collab_space_agent`）；一旦入群且处于启用态，空间内所有有效成员即可在群内 `@` 唤醒该 Agent。
- **单员双模凭据（`credential_mode`）**：
  - **`shared_delegated`（群共用委托凭据）**：仅当操作人自身对该 Agent 及其全部绑定 `AgentMcpConnection` 具备有效凭据调用权（连接所有者或已获 `allow_credentials` / `share_credentials` 授权）时方可配置，并记录 `delegated_by_user_id = actor.id`。运行时 `AgentRun.credential_actor_id = delegated_by_user_id`，按委托人身份执行 `snapshot_run_mcp_tools` 与运行期连接复核。当 `delegated_by_user_id` 被移出空间、账号停用或连接撤权时，认领守卫（`RunClaimGuard`）与运行期校验即时阻断并级联取消受影响在途 Run，同时向空间推送明确故障通知。
  - **`trigger_user`（按发起人权限执行）**：运行时 `AgentRun.credential_actor_id = triggered_by_user_id`，直接基于现有 `McpConnectionShare` 校验当前 `@` 发起人本人对该 Agent 所绑连接器的调用与凭据权限，无需每人重复创建同名连接器。
- **空间内禁用跨人个人记忆**：协作空间运行一律不注入任何个人长期记忆，防止个人隐私跨群外泄。

### 2.3 内核确定性 `private_to_trigger` 污点标记与发起人一键公开

不依赖大模型提示词自行判断是否涉密或双写“脱敏摘要 + 私密明细”，避免提示词注入与漏脱敏风险：

- **确定性污点升级**：空间交互式 `AgentRun` 记录 `space_visibility`（默认 `space_public`）。当运行属于 `trigger_user` 模式且实际挂载/调用了非全群公开共享凭据（即 `connection.share_credentials` 为 `False`）的受限连接器工具，或本轮输入引用了 `private_to_trigger` 文件/任务线程时，内核在预检或工具调用节点**确定性地将 `space_visibility` 单向锁定为 `private_to_trigger`**（不可自动降级）。
- **私密结果落盘与固定回执**：当 `space_visibility = 'private_to_trigger'` 时，运行详情与 `/runs/{id}/stream` 实时流仅 `triggered_by_user_id` 本人可读；完成后的助手正文与生成交付物均以 `visibility = 'private_to_trigger'`、`visible_to_user_id = triggered_by_user_id` 写入 `yp_collab_message` 与 `yp_collab_file`，同时向群公共时间线追加一条不含任何模型输出内容的固定模板系统回执（`space_public`，提示“已按发起人个人权限完成执行，结果仅发起人可见”）。
- **人工审阅后一键公开**：提供显式公开接口（`POST /api/v2/spaces/{space_id}/messages/{message_id}/publish` 与 `POST /api/v2/spaces/{space_id}/files/{file_id}/publish`），仅 `visible_to_user_id` 本人可将审阅无涉密的指定私密回复或文件转为 `space_public` 并广播空间事件。
- **五处强隔离防线**：
  1. `GET /api/v2/spaces/{space_id}/messages`：SQL 强制过滤 `(visibility = 'space_public' OR visible_to_user_id = :actor_id)`；
  2. `GET /api/v2/spaces/{space_id}/events`（SSE）：Redis 流仅传 `{seq}` / 轻量事件类型，各连接按自身 `actor.id` 从数据库查询过滤后下发；
  3. `GET /api/v2/spaces/{space_id}/files` 与版本链查询：SQL 强制过滤非本人的 `private_to_trigger` 文件记录；
  4. `GET /api/v2/artifacts/{id}/content`（含切片与详情）及 `GET /api/v2/runs/{id}`（含 `/stream`）：经注册的空间访问钩子校验空间成员身份与 `visible_to_user_id == actor.id`；
  5. `RunContextProvider`（群上下文滑窗）与沙箱 `/input` 挂载：严格按 `run.triggered_by_user_id` 过滤，结合按任务独立 `thread_id`，彻底阻断跨人检查点或跨 Agent 转述泄漏。

### 2.4 多人署名 `steer`、写操作双门禁审批与放行 Scope

- **多人中途引导（`steer`）**：`space_public` 运行允许空间内任意有效成员调用 `POST /api/v2/runs/{run_id}/steer`，`pending_steering_messages` 单条记录 `{text, sender_user_id, sender_name, created_at}`，注入模型时保留发言人署名；`private_to_trigger` 运行仅允许发起人本人 `steer`。
- **写操作双门禁审批**：
  - `trigger_user` 运行的写操作审批**强制仅允许 `triggered_by_user_id` 本人决议**，防止他人代批消耗发起人个人权限的写操作；
  - `shared_delegated` 运行（及 P1 群自动任务 `wait_approval`）按该 Agent 在空间配置的 `approval_policy`（`trigger_user` 发起人 | `space_admin` 空间 `owner`/`admin` | `agent_owner` 凭据委托人 `delegated_by_user_id`）校验操作人角色，并由服务端复核底层连接授权有效；
  - 空间任务总览与中断详情统一动态计算返回 `can_current_user_approve: bool`。
- **放行范围（Scope）**：交互式群任务采用按任务独立 `thread_id`，审批仅开放 `once`（仅本次）与 `tool`（仅本任务线程内），不开放跨人跨任务的永久群级免审；群自动任务（P1）直接复用 `Automation.standing_grants`，允许具备审批权的管理员授予或撤销“本自动任务常驻允许（Standing Grant）”。

---

## 3. 数据模型与架构边界

### 3.1 新增空间域表（`app/models/space.py`，共 5 张表）

所有表与列均附完整中文 `comment`，随既有模型统一维护在单基线迁移 `migrations/versions/001_initial.py`（ORM 总表数由 31 张增至 36 张）：

| 表名 | 核心字段与约束 |
| --- | --- |
| `yp_collab_space` | `id` (UUID PK)、`title` (128)、`context_prompt` (Text)、`default_model_id` (int \| null)、`default_approval_policy` (`trigger_user \| space_admin \| agent_owner`)、`automation_manage_policy` (`admins_only \| all_members`)、`last_seq` (BigInt，事务内原子递增)、`archived` (bool)、`version` (int 乐观锁)、审计字段 |
| `yp_collab_space_member` | `space_id`、`user_id`（唯一 `(space_id, user_id)`）、`role` (`owner \| admin \| member`)、`last_read_seq` (BigInt)、`joined_at`、`removed_at` |
| `yp_collab_space_agent` | `space_id`、`agent_id`（唯一 `(space_id, agent_id)`）、`added_by_user_id`、`credential_mode` (`trigger_user \| shared_delegated`)、`delegated_by_user_id` (int \| null)、`access_tier` (`read_only \| controlled_write`)、`approval_policy` (`trigger_user \| space_admin \| agent_owner`)、`workspace_mode` (`isolated \| readonly`，默认 `isolated`)、`enabled` (bool)、`removed_at` |
| `yp_collab_message` | `id` (UUID PK)、`space_id`、`seq` (BigInt，唯一 `(space_id, seq)`)、`sender_type` (`user \| agent \| system \| automation`)、`sender_user_id`、`sender_agent_id`、`visibility` (`space_public \| private_to_trigger`)、`visible_to_user_id`、`content` (Text)、`mentions` (JSON)、`reply_to_seq` (BigInt \| null)、`run_id`、`automation_id`、`automation_dispatch_id`、`payload` (JSON)、`withdrawn_at`、`withdrawn_by_user_id` |
| `yp_collab_file` | `id` (UUID PK)、`space_id`、`artifact_id`、`filename` (255)、`version_no` (int，同 `(space_id, filename, visibility, visible_to_user_id)` 单调递增)、`source_type` (`user_upload \| agent_generated \| automation_generated`)、`visibility`、`visible_to_user_id`、`producer_user_id`、`producer_agent_id`、`run_id`、`message_seq`、`change_summary` (255)、`removed_at`、`removed_by_user_id` |

### 3.2 既有表轻量可选列扩展（向后兼容零破坏）

既有个人会话、运行、产物与自动化的空间关联字段均为空值（`NULL`），原有私有隔离契约完全不变：

- `AgentConfig`（`app/models/agent.py`）：新增 `visibility`（`private | public`，默认 `private`）。
- `AgentRun`（`app/models/run.py`）：新增 `space_id` (UUID \| null)、`triggered_by_user_id` (int \| null)、`credential_actor_id` (int \| null)、`trigger_message_seq` (BigInt \| null)、`space_visibility` (`space_public | private_to_trigger`，默认 `space_public`)；`pending_steering_messages` 项兼容新增 `sender_user_id` 与 `sender_name`。
- `Automation` & `AutomationDispatch`（`app/models/automation.py`，P1）：`Automation` 新增 `space_id` (UUID \| null)；`AutomationDispatch` 新增 `broadcast_message_seq` (BigInt \| null)。

### 3.3 服务域与单向依赖守卫

新增第 14 个登记服务域 `app/services/spaces/`，严格遵守 `tests/test_architecture_imports.py` 全部边界守卫（同步更新 `allowed_domains`、ORM 表数量断言与 `spaces` 域封装测试）：

- **单层平铺模块**（空白 `__init__.py`，不反向依赖 `app.services.worker`，`app.models.space` 仅允许在 `app/services/spaces/` 与 `app/models/` 内访问）：
  - `service.py`：空间 CRUD、成员角色治理、Agent 入群准入与凭据委托校验及退群级联撤权；
  - `timeline.py`：群消息发送、单事务 `last_seq` 递增、并发 `@Agent` Run 派生入队、`reply_to_seq` 同任务续聊、撤回与私密回复一键公开；
  - `files.py`：群文件上传、运行交付物自动归档与版本演进、版本链查询与私密文件一键公开；
  - `hooks.py`：向 `app/services/runs/hooks.py`、`app/services/artifacts/access.py`（新增只读授权扩展钩子）与 `app/services/sessions/delegation.py` 注册空间上下文注入、认领守卫、完成自动落消息/落群文件、`private_to_trigger` 污点锁定、以及跨成员 Run 读取/`steer`/审批/取消鉴权；
  - `streaming.py`：基于 `_RedisStreamHub` + `LiveStreamSubscription` 提供空间级统一 SSE；
  - `automations.py`（P1）：空间自动任务鉴权与全状态（`running` / `waiting_approval` / `completed` / `failed` / `paused` / `skipped`）群播报卡片同步。
- **契约与薄路由**：新增 `app/core/enums/space.py`、`app/schemas/space.py`（所有字段具备中文 `description` 与 `examples`）及 `app/api/v2/spaces.py`（仅 `GET` / `POST`，全量 `response_model`，零 SQLAlchemy 直查）。

---

## 4. API v2 接口契约全景

严格延续 y-point v2 的 `GET` / `POST` 风格、RFC 9457 `ProblemDetails`、`If-Match` 乐观锁与 `Idempotency-Key` 幂等规范：

| 分组 | 方法与路径 | 说明 |
| --- | --- | --- |
| 空间管理 | `POST /api/v2/spaces`、`GET /api/v2/spaces`、`GET /api/v2/spaces/{space_id}` | 创建空间（支持一步传入成员、单员权限配置与治理策略）；分页聚合未读数、`@我`、待审批、运行中、异常自动任务计数与最新消息摘要 |
| 空间管理 | `POST /api/v2/spaces/{space_id}/update`、`POST /api/v2/spaces/{space_id}/delete`、`POST /api/v2/spaces/{space_id}/read` | 局部更新（`If-Match`）、群主软删除与上报个人已读游标 `last_read_seq` |
| 成员与 Agent | `GET/POST /api/v2/spaces/{space_id}/members`、`POST .../members/{user_id}/{update,remove}` | 成员列表、邀请、调角色与移出（实时断流并级联校验其作为 `delegated_by_user_id` 的共用 Agent） |
| 成员与 Agent | `GET/POST /api/v2/spaces/{space_id}/agents`、`POST .../agents/{agent_id}/{update,remove}` | 群内 Agent 列表与健康态、拉入（自有或 `public`）、切换 `credential_mode`/`access_tier`/`approval_policy` 与移出 |
| 群聊与事件流 | `GET/POST /api/v2/spaces/{space_id}/messages`、`POST .../messages/{message_id}/{withdraw,publish}` | 按 `seq` 游标分页（自动过滤 `private_to_trigger`）；结构化 `mention_agent_ids` 并发建 Run 不阻塞；撤回与发起人私密回复一键公开 |
| 群聊与事件流 | `GET /api/v2/spaces/{space_id}/events?after_seq=...` | 空间统一 SSE：按 `seq` 增量补拉并推送消息、运行态、中断、文件、成员与自动任务变更，按连接用户严格过滤 `private_to_trigger` |
| 任务与复用流 | `GET /api/v2/spaces/{space_id}/runs`；复用 `/api/v2/runs/{run_id}` 及 `stream` / `steer` / `cancel` / `interrupts/{id}/resolve` | 空间任务总览（待确认 > 运行中 > 异常 > 已完成，含 `can_current_user_approve`）；单任务标签页直接复用现成 Run 流与控制接口并接入空间权限钩子 |
| 群文件与版本 | `GET /api/v2/spaces/{space_id}/files`、`GET .../files/{file_id}/versions`、`POST .../files/upload`、`POST .../files/{file_id}/{delete,publish}` | 群文件总览（按文件名收敛最新版与 `version_count`）、历史版本链、直传、移除与私密文件一键公开；下载复用 `GET /api/v2/artifacts/{id}/content` 空间鉴权 |
| 群自动任务（P1） | `GET/POST /api/v2/spaces/{space_id}/automations`、`GET .../automations/{id}`、`POST .../automations/{id}/{update,pause,resume,delete,trigger}`、`GET .../dispatches`、`POST .../standing-grants/revoke` | 空间自动任务全生命周期、全状态群播报定位（`broadcast_message_seq`）与 Standing Grant 撤销 |

---

## 5. 分阶段实施路线

- **P0（核心群聊、单员细粒度权限、并发任务与隐私隔离闭环）**：
  1. 枚举、ORM 模型（`AgentConfig.visibility`、`AgentRun` 空间列、`app/models/space.py` 5 表）、单基线迁移 `001_initial.py` 与 `test_architecture_imports.py` 门禁更新；
  2. `spaces/service.py`（空间 CRUD、成员治理、自有/`public` Agent 入群与 `shared_delegated`/`trigger_user` 准入及退群级联撤权）；
  3. `spaces/timeline.py`、`spaces/hooks.py` 与 `runs` / `delegation` 跨成员钩子扩展（结构化并发 `@Agent`、主控群内委派、按任务 `thread_id` + 群上下文滑窗、多人署名 `steer`、写操作双门禁审批、`private_to_trigger` 确定性污点锁定与一键公开）；
  4. `spaces/files.py`、`spaces/streaming.py`、`app/schemas/space.py`、`app/api/v2/spaces.py`（群文件版本链、产物下载空间鉴权、基于 `_RedisStreamHub` 的空间统一 SSE 及完整分层测试）。
- **P1（群自动任务闭环）**：
  1. `Automation` 绑定 `space_id` 与 `AutomationDispatch.broadcast_message_seq`；
  2. `spaces/automations.py` 与 `/api/v2/spaces/{space_id}/automations*` 薄路由、全状态群播报卡片（无静默模式）、自动交付物归档至 `yp_collab_file` 版本链及空间管理员 Standing Grant 授权/撤销回归测试。
