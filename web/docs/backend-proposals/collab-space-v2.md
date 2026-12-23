# 提案：基于 API v2 的多人多 Agent 协作群聊、单员细粒度权限与群自动任务方案

> 状态：已提交 [RezaFeng/AIP#30](https://github.com/RezaFeng/AIP/issues/30)
> 参考上游背景：[ExileLine/y-point#65](https://github.com/ExileLine/y-point/issues/65)（`feat(collab-space): 新增 B 端多人多 Agent 协作空间`）
> 提出方：南枢前端（`nashu-aip`）。基线：后端 `refactor/major` `b6d9897`。

## 1. 业务场景与已定稿交互

南枢已完成多人多 Agent 协作群聊的完整原型设计（`02D`：`02.16` ~ `02.21`），面向电力等政企跨专业协同场景（如迎峰度冬保电、设备缺陷排查与停电检修协同），核心业务诉求如下：

1. **真人群聊 + 多 Agent 并发不阻塞**：
   - 群内普通人类发言仅作同步沟通，不触发 Agent；
   - 明确 `@` 单个或多个 Agent 时触发并行执行；多位成员可同时 `@` 不同 Agent，主群输入框始终保持可发送状态；
   - Agent 回复卡片携带对触发消息的引用锚点（`reply_to_seq`），避免多人交错消息流中上下文错位。
2. **单 Agent 细粒度执行权限（两种模式逐员可选）**：
   - 入群的每位 Agent 均可独立配置执行凭据模式：
     - **`trigger_user`（按发起人权限执行）**：调用连接器/工具/知识库时使用当前 `@` 发起人的权限（适用于涉及写操作审批或涉密台账检索的 Agent）；
     - **`shared_delegated`（群共用凭据，由授权人委托）**：全群成员均可借用引入人/授权人对该 Agent 绑定的连接器凭据执行只读或受控分析任务（适用于班组共用只读台账查询，避免每名成员重复配置 Token）。
   - 命中发起人独有权限的敏感数据时，群主时间线仅展示脱敏摘要，敏感提醒消息与原始明细文件按发起人隔离（`private_to_trigger`），仅发起人本人可见、可预览、可下载。
3. **统一 4 根标签右侧工作区 + 动态独立标签页**（衔接个人对话多智能体编排心智）：
   - **任务**：按关注优先级汇总群内全部并发 Agent 任务（待确认 > 运行中 > 异常 > 已完成），点击任意任务在右侧新开可关闭标签页查看完整思考/调用过程、多人中途补充引导（`steer`，标注补充人）与群权限感知审批卡片（仅具审批权成员可操作，其余成员只读可见）；
   - **文件**：统一归集成员上传附件、Agent 交付物与自动任务交付物，支持按来源筛选、同名文件版本演进（`v1 -> v2 -> vN`）、版本历史回溯、预览与一键引用到群聊、以及 `private_to_trigger` 权限隔离；
   - **自动任务**：支持在协作群内绑定定时/间隔/Webhook/一次性自动任务，**全状态自动播报至群聊（无静默模式）**——包含开始/完成（附关键指标摘要与交付物）、待审批挂起（支持「仅本次允许 / 本任务常驻允许（Standing Grant）/ 拒绝」）、以及连续失败熔断暂停告警；群成员可直接针对播报消息 `@Agent` 接续人工协同；
   - **成员**：维护群协作背景（`context_prompt`，群内所有 Agent 自动共享）、群内 Agent 及各自执行权限模式、同事角色（`owner` / `admin` / `member`）与群治理策略。
4. **新成员历史可见性**：新邀请入群的同事默认可见入群前的全部公开群聊消息与群文件（`private_to_trigger` 敏感隔离内容除外）。

---

## 2. 现状限制与代码位置（基线 `b6d9897`）

当前 y-point 已完成 API v2 迁移、子代理后台脱钩与个人自动化引擎，但仍完全围绕**单用户私有隔离（`owner_id == actor.id`）**设计：

1. **会话与运行全链路私有隔离**：
   - `app/models/session.py`（`AgentSession.owner_id`）与 `app/services/sessions/service.py`（`get_visible_session`、`ensure_main_thread_idle` 等）严格校验 `AgentSession.owner_id == owner_id`，无多人协作空间域与成员角色模型；
   - `app/models/run.py`（`AgentRun.owner_id`、`AgentRunMessage`）未区分「会话归属」「触发用户（`triggered_by_user_id`）」与「凭据执行身份（`credential_actor_id`）」。
2. **运行观察、引导与审批不支持多人协作**：
   - `app/api/v2/runs.py`（`GET /runs/{id}`、`stream`、`steer`、`cancel`、`interrupts/resolve`）仅放行 `run.owner_id == actor.id`；
   - `AgentRun.pending_steering_messages` 仅存文本，缺少多人场景下的 `sender_user_id` / `sender_name`；
   - `RunInterrupt` 审批未支持按协作空间角色或发起人身份返回 `can_current_user_approve` 与服务端多角色门禁校验。
3. **文件产物缺少空间共享、敏感隔离与跨源版本链**：
   - `app/models/artifact.py`（`Artifact.owner_id`）与 `app/api/v2/artifacts.py` 仅允许文件所有者访问；`visibility` 仅有 `deliverable` / `internal`，缺少空间共享可见性（`space_public` vs `private_to_trigger`）及跨运行、跨成员的同名版本链管理。
4. **自动化规则仅支持个人维度**：
   - `app/models/automation.py`（`Automation`、`AutomationDispatch`）与 `app/api/v2/automations.py` 仅归属个人 `owner_id` 与个人站内收件箱，无法绑定至协作空间，也不支持向群聊时间线全状态播报与交付物自动归入群文件。
5. **相对 #65 早期规划的演进补充**：
   - `#65` 提出于 v1 阶段（`/api/v1/spaces/...`、白板与待办）。结合当前 API v2 架构及已落地的子代理/自动化基础设施，本提案将其细化收敛为 `/api/v2/spaces/*` 契约，补齐**单 Agent 细粒度 `credential_mode`**、**`private_to_trigger` 敏感隔离**、**群文件版本演进**、**单任务多人 `steer` 与权限感知审批**以及**群自动任务全状态播报**。

---

## 3. 建议的数据模型

新增独立协作空间域表（不破坏既有个人 `AgentSession` / `Automation`），并轻量扩展既有 `AgentRun` / `Automation` 表：

### 3.1 新增空间域核心表

1. **`yp_collab_space`（协作空间）**：
   - `id` (UUID PK)、`title` (String 128)、`context_prompt` (Text，群协作背景与目标，自动注入群内 Agent 上下文)
   - `default_model_id` (int | null)、`lead_agent_id` (int | null，可选主控 Agent)
   - `default_approval_policy` (`trigger_user | space_admin | agent_owner`)
   - `automation_manage_policy` (`admins_only | all_members`，默认 `admins_only`)
   - `last_seq` (BigInt，空间内消息/事件单调序号，事务内原子递增)
   - `archived` (bool)、`version` (int，乐观锁)、`is_deleted`、审计时间字段
2. **`yp_collab_space_member`（真人成员）**：
   - `space_id`、`user_id`（唯一约束 `(space_id, user_id)`）、`role` (`owner | admin | member`)
   - `last_read_seq` (BigInt，用于计算个人未读数与 `@我` 定位)、`joined_at`、`removed_at`
3. **`yp_collab_space_agent`（群内 Agent 与单员细粒度权限）**：
   - `space_id`、`agent_id`（唯一约束 `(space_id, agent_id)`）、`added_by_user_id`
   - `credential_mode` (`trigger_user | shared_delegated`)：**单 Agent 细粒度凭据模式**
   - `delegated_by_user_id` (int | null，仅 `shared_delegated` 必填，记录凭据授权人)
   - `access_tier` (`read_only | controlled_write`，默认 `read_only`)
   - `approval_policy` (`trigger_user | space_admin | agent_owner`，覆盖空间默认审批策略)
   - `workspace_mode` (`isolated | readonly`，群内默认 `isolated` 隔离工作区防多任务写竞争)
   - `session_id` (UUID，该 Agent 在本空间持有的独立 `AgentSession` 句柄)
   - `last_read_seq` (BigInt，该 Agent 已消费的空间消息增量游标)
   - `enabled` (bool)、`removed_at`
4. **`yp_collab_message`（空间统一时间线）**：
   - `id` (UUID PK)、`space_id`、`seq` (BigInt，唯一约束 `(space_id, seq)`)
   - `sender_type` (`user | agent | system | automation`)
   - `sender_user_id` (int | null)、`sender_agent_id` (int | null)
   - `visibility` (`space_public | private_to_trigger`，默认 `space_public`)
   - `visible_to_user_id` (int | null，当 `visibility = 'private_to_trigger'` 时必填)
   - `content` (Text)、`mentions` (JSON：`[{type: 'user'|'agent', id, name}]`)、`reply_to_seq` (BigInt | null)
   - `run_id` (UUID | null)、`automation_id` (UUID | null)、`automation_dispatch_id` (UUID | null)
   - `payload` (JSON | null，承载自动任务结构化指标摘要、待审批/熔断卡片元信息或脱敏引用)
   - `withdrawn_at`、`withdrawn_by_user_id`
5. **`yp_collab_file`（群文件与版本链）**：
   - `id` (UUID PK)、`space_id`、`artifact_id` (UUID，关联 `yp_artifact`)
   - `filename` (String 255)、`version_no` (int，同 `(space_id, filename, visibility, visible_to_user_id)` 单调递增)
   - `source_type` (`user_upload | agent_generated | automation_generated`)
   - `visibility` (`space_public | private_to_trigger`)、`visible_to_user_id` (int | null)
   - `producer_user_id` (int | null)、`producer_agent_id` (int | null)
   - `run_id` (UUID | null)、`message_seq` (BigInt | null)、`change_summary` (String 255 | null)
   - `removed_at`、`removed_by_user_id`

### 3.2 复用并轻量扩展既有表

- **`AgentRun`（`app/models/run.py`）**：新增可选字段 `space_id` (UUID | null)、`triggered_by_user_id` (int | null)、`credential_actor_id` (int | null)、`trigger_message_seq` (BigInt | null)；`pending_steering_messages` 单条结构补充 `sender_user_id` 与 `sender_name`。
- **`Automation`（`app/models/automation.py`）**：新增可选字段 `space_id` (UUID | null)；空间自动任务固定采用**全状态群播报（无静默模式）**，每次进入 `running` / `waiting_approval` / `completed` / `failed` / `paused(consecutive_failures)` / `skipped` 均关联写入或更新 `yp_collab_message`（`sender_type='automation'`）并广播空间 SSE。

---

## 4. 建议的 API v2 接口契约

严格延续 y-point v2 的 `GET`/`POST` 风格、RFC 9457 `ProblemDetails`、`If-Match` 乐观锁与 `Idempotency-Key` 幂等规范：

### 4.1 协作空间与列表聚合

| 方法与路径                              | 说明                                                                                                                                                                                                                           |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `POST /api/v2/spaces`                   | 创建协作空间（支持一步传入 `title`、`context_prompt`、`default_model_id`、`member_user_ids`、带单员 `credential_mode`/`access_tier`/`approval_policy` 的 `agents` 列表与 `automation_manage_policy`）                          |
| `GET /api/v2/spaces`                    | 分页查询当前用户所在协作空间，每项聚合返回 `unread_count`、`has_mention_me`、`pending_approval_count`、`active_run_count`、`failed_automation_count`、`member_count`、`agent_count`、`last_message_preview`、`last_message_at` |
| `GET /api/v2/spaces/{space_id}`         | 获取空间详情（含治理策略与当前用户角色）                                                                                                                                                                                       |
| `POST /api/v2/spaces/{space_id}/update` | 局部更新标题、协作背景、默认模型、治理策略、归档态（带 `If-Match`）                                                                                                                                                            |
| `POST /api/v2/spaces/{space_id}/delete` | 软删除/解散协作空间（仅 `owner`）                                                                                                                                                                                              |
| `POST /api/v2/spaces/{space_id}/read`   | 上报当前用户已读游标 `last_read_seq`                                                                                                                                                                                           |

### 4.2 成员与单 Agent 细粒度权限管理

| 方法与路径                                                | 说明                                                                                                                 |
| --------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v2/spaces/{space_id}/members`                   | 查看空间成员列表（角色、部门、加入时间）                                                                             |
| `POST /api/v2/spaces/{space_id}/members`                  | 邀请真人成员入群（`owner`/`admin`）                                                                                  |
| `POST /api/v2/spaces/{space_id}/members/{user_id}/update` | 调整成员角色（`admin` / `member`，转让群主等）                                                                       |
| `POST /api/v2/spaces/{space_id}/members/{user_id}/remove` | 移出成员（实时撤销空间访问权，并级联校验其作为 `delegated_by_user_id` 授权的共用 Agent）                             |
| `GET /api/v2/spaces/{space_id}/agents`                    | 查看群内 Agent 列表及各自 `credential_mode`、`delegated_by_user_id`、`access_tier`、`approval_policy` 与连接器健康态 |
| `POST /api/v2/spaces/{space_id}/agents`                   | 拉入 Agent 并配置单员 `credential_mode` / `access_tier` / `approval_policy`                                          |
| `POST /api/v2/spaces/{space_id}/agents/{agent_id}/update` | 调整单个 Agent 的凭据模式（在 `trigger_user` 与 `shared_delegated` 间切换）、读写档位或审批策略                      |
| `POST /api/v2/spaces/{space_id}/agents/{agent_id}/remove` | 移出 Agent（终止其挂起任务并阻断后续唤醒）                                                                           |

### 4.3 群聊消息、并发唤醒与空间级统一 SSE

| 方法与路径                                                      | 说明                                                                                                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v2/spaces/{space_id}/messages`                        | 按 `seq` 游标分页读取空间消息（新成员可见全部历史 `space_public` 消息；服务端自动过滤不属于当前用户的 `private_to_trigger` 消息）                                                                                                                                                                                                             |
| `POST /api/v2/spaces/{space_id}/messages`                       | 发送群消息（带 `Idempotency-Key`）。支持 `content`、`mention_agent_ids`、`mention_user_ids`、`reply_to_seq`、`artifact_ids`（新上传或引用已有群文件）、`skill_ids`。无 `@Agent` 且未设 `lead_agent_id` 时仅持久化并广播真人群聊消息；含多个 `@Agent` 时原子创建对应数量的并发 `AgentRun` 并立即返回消息与派生 `runs` 句柄，**不阻塞主群输入** |
| `POST /api/v2/spaces/{space_id}/messages/{message_id}/withdraw` | 撤回消息（发送人本人或 `owner`/`admin`）                                                                                                                                                                                                                                                                                                      |
| `GET /api/v2/spaces/{space_id}/events?after_seq=...`            | 空间级统一 SSE：按 `seq` 补拉并实时推送 `message.created`、`message.withdrawn`、`run.state`、`run.interrupt`、`file.updated`、`automation.dispatch`、`member.updated`；对 `private_to_trigger` 事件仅向目标 `visible_to_user_id` 的 SSE 连接下发                                                                                              |

### 4.4 空间任务总览与单任务独立标签页

| 方法与路径                                                                                          | 说明                                                                                                                                                                                                                                                                                                                              |
| --------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v2/spaces/{space_id}/runs`                                                                | 空间任务总览（按优先级排序：待确认 > 运行中 > 异常 > 已完成；返回触发人、执行 Agent、`credential_mode`、`execution_identity`、当前阶段、交付物及 `can_current_user_approve`）                                                                                                                                                     |
| 复用 `/api/v2/runs/{run_id}` 及 `stream` / `steer` / `cancel` / `interrupts/{interrupt_id}/resolve` | 扩展空间成员鉴权：空间有效成员可查看空间内公开任务的详情、事件流（`GET /runs/{id}/stream?after=...`）并发送中途引导（`POST /runs/{id}/steer`，记录 `sender_user_id`/`sender_name`）；写操作审批（`resolve`）与取消（`cancel`）由服务端严格校验 `approval_policy` 与实际连接器权限；对 `private_to_trigger` 任务流仅允许发起人读取 |

### 4.5 群文件总览与版本溯源

| 方法与路径                                               | 说明                                                                                                                                                                                                  |
| -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v2/spaces/{space_id}/files`                    | 查看群文件总览：支持 `source_type` 与关键词筛选，按文件名收敛展示最新版本并附 `version_count`、`visibility`、`producer_name`、`run_id`、`message_seq`；自动过滤非当前用户的 `private_to_trigger` 文件 |
| `GET /api/v2/spaces/{space_id}/files/{file_id}/versions` | 查询同名文件的历史版本链（`v1..vN`、每版变更摘要、产出人/Agent、产出任务 ID 与下载句柄）                                                                                                              |
| `POST /api/v2/spaces/{space_id}/files/upload`            | 直接上传文件至群文件库（或在发消息时自动挂入群文件）                                                                                                                                                  |
| `POST /api/v2/spaces/{space_id}/files/{file_id}/delete`  | 移除群文件（上传者或 `owner`/`admin`）                                                                                                                                                                |
| 复用 `GET /api/v2/artifacts/{id}/content`                | 扩展鉴权：当 `artifact` 归属某 `yp_collab_file` 且未移除时，校验当前用户为空间有效成员且满足 `visibility` 约束（`space_public` 或 `visible_to_user_id == actor.id`）                                  |

### 4.6 群自动任务（全状态播报，无静默模式）

| 方法与路径                                                                                        | 说明                                                                                                                                                         |
| ------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `GET /api/v2/spaces/{space_id}/automations`                                                       | 查询绑定到本空间的全部自动任务规则（含运行中/待审批/已开启/异常暂停状态汇总、下次运行时间、Standing Grant 数量与最近派发态）                                 |
| `POST /api/v2/spaces/{space_id}/automations`                                                      | 创建群自动任务（复用 `once`/`cron`/`interval`/`webhook` 触发器与 `wait_approval`/`deny_unapproved`/`auto_approve` 策略；按 `automation_manage_policy` 鉴权） |
| `GET /api/v2/spaces/{space_id}/automations/{automation_id}`                                       | 查看群自动任务详情（含规则配置与 Standing Grant 清单）                                                                                                       |
| `POST /api/v2/spaces/{space_id}/automations/{automation_id}/{update,pause,resume,delete,trigger}` | 更新、暂停、恢复、删除或手动试跑群自动任务                                                                                                                   |
| `GET /api/v2/spaces/{space_id}/automations/{automation_id}/dispatches`                            | 分页查询近期运行历史（每条返回 `dispatch_state`、`reason_code`、`run_id`、`broadcast_message_seq` 便于一键定位群播报）                                       |
| `POST /api/v2/spaces/{space_id}/automations/{automation_id}/standing-grants/revoke`               | 撤销全部或单个工具的常驻放行授权                                                                                                                             |

---

## 5. 兼容、并发与安全边界

1. **向后兼容零破坏**：
   - 所有既有个人 `AgentSession`、`AgentRun`、`Artifact`、`Automation` 的 `space_id` 均为 `NULL`，原有私有隔离与接口契约完全不变。
2. **凭据授权与撤权红线**：
   - 仅当操作人自身对该 Agent 及其绑定连接器具备有效调用权限时，才允许将其配置为 `shared_delegated` 并记为 `delegated_by_user_id`；
   - 当 `delegated_by_user_id` 被移出空间、账号停用、或对应连接器凭据失效/撤权时，运行时即时阻断并向空间推送明确故障提示；
   - `controlled_write` 写操作审批在服务端按 `approval_policy` + 连接器实际权限做双校验，绝不依赖前端隐藏按钮；
   - 协作空间内强制禁用个人长期记忆（`personal_memory`），杜绝个人隐私跨群泄漏。
3. **敏感结果五处强隔离（`private_to_trigger`）**：
   - 在 `GET /messages`、空间级 SSE 广播、`GET /files`、`GET /artifacts/{id}/content` 以及**后续其他 Agent 的增量上下文拼装** 5 处均强制过滤 `visibility = 'private_to_trigger' AND visible_to_user_id != actor.id`，防止私密数据经其他 Agent 的上下文被间接转述给群成员。
4. **并发调度与防循环保护**：
   - 空间内不同 Agent 之间完全并行；同一空间内的同一 Agent 按触发 `seq` 串行排队，保证其专属 `AgentSession` 检查点与 `last_read_seq` 无写冲突；
   - `@` 语法解析忽略代码块、引用块与引号内文本，禁止 Agent 自触发；跨 Agent 协作延续防死循环预算护栏。

---

## 6. 建议分阶段实施

- **P0（核心群聊与单员权限闭环）**：空间 CRUD、成员与单 Agent 细粒度权限（`trigger_user` / `shared_delegated`）、群聊消息与并发 `@Agent` 唤醒、空间级统一 SSE、任务总览与单任务 `stream` / `steer` / 权限感知审批、群文件上传/归档/版本链与 `private_to_trigger` 隔离。
- **P1（群自动任务闭环）**：`Automation` 绑定 `space_id`、全状态群播报卡片（完成/待审批含 Standing Grant/异常熔断）、自动任务交付物自动归入群文件、群内自动任务详情与运行记录定位。
- **P2（增强体验）**：群消息全文检索、空间级用量与预算上限、跨 Agent 结构化委派回执与群任务清单联动。
