# 多人多 Agent 协作空间（Collab Spaces）

[文档总览](README.md) · [项目首页](../README.md) · [ADR-0004](adr/0004-collab-space-multi-agent-architecture.md)

多人多 Agent 协作空间（**Collab Space**）为跨角色团队提供 100% 共享的群聊式多智能体协作场域：群内消息、多话题 `AgentSession`、运行进度、交付产物与共享群文件对空间有效成员完全共享可见，绝不注入任何成员的个人长期记忆，也禁止将个人默认 `Leader Agent` 拉入群中。HTTP 接口与 Schema 以 [app/api/v2/spaces.py](../app/api/v2/spaces.py) 与 [app/schemas/space.py](../app/schemas/space.py) 为唯一真相源。

## 1. 模块边界

`app/services/spaces/` 为严格单层平铺的 7 模块领域，受 [tests/test_architecture_imports.py](../tests/test_architecture_imports.py) 显式白名单与单向依赖守卫约束（禁止导入 `harness`、`sandbox`、`worker`、`projects` 及 `models.session`/`automation`/`project`/`artifact`）：

- `app/models/space.py`：持久化 5 张业务表（`yp_collab_space`、`yp_collab_space_member`、`yp_collab_space_agent`、`yp_collab_message`、`yp_collab_file`）。
- `app/services/spaces/service.py`：空间 CRUD、O(1) 列表聚合（未读/`@我`/待审批含子代理冒泡/运行中/最新摘要）、任务面板父子树（`SpaceRunSummaryOut.children`）组装、群主行锁转让、空间专属内置群助手实体配置（`ensure_space_assistant_agent`、`GET/POST /api/v2/spaces/{space_id}/assistant*`）、SSOT 可运行专职智能体资格判定（`load_runnable_space_specialists` / `get_runnable_space_specialist`）、话题会话管理与退群级联撤权。
- `app/services/spaces/timeline.py`：两阶段无锁 `post_space_message`、结构化 `@` 唤醒、`mention_only`/`smart_assist` 引用续接边界与 `around_seq` 双向锚点分页（排队任务改单统一由全局 `POST /api/v2/runs/{run_id}/update-queued` 承接）。
- `app/services/spaces/router.py`：零独立表派生共享黑板（`SpaceBlackboardSnapshot`）、只读话题会话决策（`decide_space_target_session`）、话轮协议态 0-Token 预筛、先归因后决策的单响应者环境感知路由（`AmbientRouteOut`）、随机令牌不可信数据隔离与 `PromptedOutput` 能力降级。
- `app/services/spaces/files.py`：群文件直传、主运行与子代理正式交付物自动归档、`is_latest` 版本链演进与全员只读 `/input` 沙箱挂载。
- `app/services/spaces/streaming.py`：复用 `app/services/runs/streaming/bus.py`（`_RedisStreamHub`）与 `post_commit` 队列提供事务后空间统一 SSE，支持 100 条循环分批追平与 30 秒周期成员鉴权复核。
- `app/services/spaces/automations.py` 与 `app/services/spaces/hooks.py`：群自动任务细粒度治理、`AUTOMATION` 全状态播报卡片、严格锚定 `RunState.COMPLETED` 检查点的增量群聊水位线、`AMBIENT` 低打扰上下文注入，以及向 `app/services/sessions/delegation.py` 与 `app/services/sessions/workspace_tasks.py` 注册的空间委派与工作区任务看板适配器。

## 2. 两阶段无锁发消息、派生黑板与单响应者智能感知

- **两阶段无锁消息提交**：`post_space_message` 先在无锁只读阶段完成 `decide_space_target_session`（`PlannedTopicRoute`）话题归属决策，再进入毫秒级 `allocate_space_seq` 写事务完成消息落库、附件归档、会话物化与 `AgentRun` 入队，彻底消除 `yp_collab_space` 行锁跨外部 LLM 网络 I/O 阻塞群内并发发言。
- **响应模式与引用边界**：空间支持 `auto_respond_mode` 为 `smart_assist`（默认）或 `mention_only`：
  - `mention_only` 模式下，未显式 `@`（包括仅引用回复 AI 历史消息）严格保持静默，不触发任何自动唤醒；
  - `smart_assist` 模式下，未显式 `@` 且未 `@` 真人同事时，引用回复未撤回的 `AGENT` 发言确定性续接原话题；若被引用的专职 Agent 已停用、移出或委托人失效，自动打标 `suppress_ambient=True` 阻断错派给其他智能体；`AUTOMATION` 播报卡片不作为交互会话直接续接。
- **派生共享黑板与单响应者路由**：
  - 未显式 `@` 时先经协议态 0-Token 预筛（仅依据 `@真人` 锁定、附件放行、空/纯表情静默与邻接话轮附和词判断，零字数/业务关键词魔法阈值）与 1.5s 无锁防抖，再基于 `SpaceBlackboardSnapshot`（封闭 `target_ref` 名册、`RUNNING > QUEUED > INTERRUPTED` 实时任务看板、`waiting_approval` 续接保护、`ROW_NUMBER()` 窗口函数按会话提取最新 AI 进展与最新共享文件）以及空间级 `router_model_id`、`router_thinking_mode`（默认 `disabled`）与 `router_prompt` 执行结构化路由。
  - 话题路由（`TopicSessionRouteOut`）与环境感知路由（`AmbientRouteOut`）均采用零默认值、先归因后动作的因果字段序，物理隔离历史背景（`seq < trigger_seq`）与当前唯一待评估发言（`seq == trigger_seq`），并用随机令牌边界隔离不可信用户文本；每次感知最多唤醒 **1 个**最匹配响应者（单个专职 Agent 或负责多角色拆解/看板管控的内置 `群助手`）；派发前执行 post-LLM TOCTOU 二次校验并完整回填消息附件与视觉上下文。

## 3. 同构双原语编排、权限审批与群自动任务治理

- **空间专属实体群助手与同构双原语编排**：每个协作空间自动维护一条空间专属的隐藏 `AgentConfig(space_id=...)` 作为内置 `群助手`（`is_space_assistant=True`）的配置载体（严格过滤出个人 `/api/v2/agents` 与跨群专职列表）。群助手与个人主控（Leader Agent）共享两套正交编排原语：
  - **幕后子代理委派汇总（`DelegationToolSource`，[app/services/sessions/delegation.py](../app/services/sessions/delegation.py)）**：支持按需委派空间内可运行专职 Agent 或临时动态分身并在幕后汇总交付（空间内禁止 `shared` 工作区模式）；
  - **台前工作区话题任务看板（`WorkspaceTaskToolSource`，[app/services/sessions/workspace_tasks.py](../app/services/sessions/workspace_tasks.py)）**：提供 `list_workspace_tasks`、`dispatch_workspace_task`、`update_queued_workspace_task`、`cancel_workspace_task` 公开看板操作，强制执行 `evaluate_space_run_access().can_cancel` RBAC 校验。
  - 群主或管理员可通过 `GET /api/v2/spaces/{space_id}/assistant` 与 `POST /api/v2/spaces/{space_id}/assistant/update` 为本群群助手按需挂载 Skills、MCP 连接、读写档位、审批策略、系统提示词、默认模型与思考模式，同时支持成员在发言框通过 `/` 临时选用技能（`skill_ids`）。若曾为群助手授权私有技能或受限 MCP 的管理员退群或停用，群助手本身**永不停用**，仅标黄提示 `credential_healthy=False` 并自动跳过受限凭据，同时保留公开 Skills、公共共享 MCP、代码沙箱与双原语编排正常运行，待现任群主或管理员重新保存授权即可恢复。
- **任务面板父子树、子代理审批冒泡与交付物归档**：群聊时间线保持仅落盘顶层主运行回复以防刷屏；任务面板 `SpaceRunSummaryOut` 嵌套 `children` 子代理列表呈现完整幕后执行进度。当子代理触发工具审批或 `AskUser` 提问挂起时，自动冒泡至空间待审批红点计数并将父任务置顶排序；当主运行完成时，一并将子代理产出的正式交付物归档至群文件库（`yp_collab_file`）。
- **直达专职限深 1 跳受控转交**：在空间内被直接唤起的专职 Agent 主运行自动注入自身 `delegation_card` 边界与空间团队简表，开放限深 1 跳的 `handoff_to_agent`（记录 `AgentRun.handoff_from_run_id` / `handoff_reason` 与 `RunTriggerSource.HANDOFF`），不越权、不混用凭据，透明展示转交轨迹。
- **审批门控与 `AMBIENT` 只读安全锁**：专职 Agent 与群助手的外部 MCP 写操作按 `access_tier`（`read_only` / `controlled_write`）与 `approval_policy`（`trigger_user` / `space_admin` / `agent_owner`）走纯 DB `RunInterrupt` 审批并强制屏蔽 `SessionApprovalScope.ALL`；由 `smart_assist` 无 `@` 主动触发的运行标记 `trigger_source=ambient`，在 `WorkspaceTaskToolSource` 中隐藏破坏性改单/取消工具、在 `AutomationToolSource` 中仅开放只读 `list_automations`，并对主运行及派生子代理的所有外部 MCP 统一强制 `read_only_only=True` 只读锁，避免未显式 `@` 时误触发外部写操作或审批打扰。
- **群自动任务治理与会话隔离**：群自动任务创建权限受 `automation_manage_policy`（`all_members` / `admins_only`）控制，单条修改、启停、试跑、停止与删除仅允许任务发起人、空间群主或空间管理员操作；自动任务禁止绑定个人默认 `Leader Agent`，其专属会话（`automation_id IS NOT NULL`）与群内人工交互对话严格隔离。
