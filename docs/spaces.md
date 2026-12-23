# 多人协作空间

[文档总览](README.md) · [架构决策](adr/0004-collab-space-multi-agent-architecture.md) · [会话与多 Agent 编排](sessions-and-orchestration.md)

成员共享时间线、任务面板和群文件。每个话题使用独立会话，同一话题按线程排队。个人会话列表不展示空间话题。

```mermaid
sequenceDiagram
    participant M as "空间成员"
    participant API as "post_space_message (timeline.py)"
    participant DB as "PostgreSQL (loom_collab_message / Run)"
    participant W as "Worker (space_routing 作业池)"
    participant R as "Router 模型"
    participant BB as "SpaceBlackboardSnapshot & SSE"

    M->>API: "发言 (mention_* / 引用 / 普通讨论)"
    API->>DB: "写事务分配 seq，派发确定性目标"
    API->>DB: "不确定目标写 routing_state=pending"
    API-->>M: "201 消息已持久化"
    W->>DB: "FOR UPDATE SKIP LOCKED 认领pending路由"
    W->>R: "锁外调用路由模型判断话题归属/环境响应"
    W->>DB: "CAS 复核未撤回并幂等 launch_space_task_run"
    W->>BB: "更新 topic_digest_json 与发布 blackboard.updated"
```

## 发言与路由

[消息入口](../app/services/spaces/timeline.py) `post_space_message` 依据请求中的 `mention_agent_ids`、`mention_user_ids`、`mention_space_assistant` 判断点名对象。正文中的 `@` 字符不会触发点名。

| 发言方式 | 路由行为 |
| --- | --- |
| 显式点名群助手或专职 Agent | 可指定多个目标，逐个确定话题。 |
| 只点名真人 | 不触发智能响应。 |
| `mention_only` 模式下未点名 Agent 或群助手 | 保持静默，包括仅引用 AI 历史消息的情况。 |
| `smart_assist` 模式下无点名，引用未撤回的 Agent 发言 | 续接原话题。若专职已停用、移出空间或委托人失效，设置 `suppress_ambient`，防止转派。自动任务播报不作为续聊入口。 |
| `smart_assist` 模式下其他未指定目标的消息 | 通过预筛后进入环境感知路由，每次最多选择一个响应者。 |

### 收到 201 后如何跟踪任务

1. `try_plan_deterministic_space_target_session` 先判断哪些目标能直接确定话题。写事务分配消息序号、保存消息和附件，并为这些目标创建运行。
2. 需要模型判断空闲话题归属或环境感知的目标在同事务将 `routing_state="pending"` 与 `routing_due_at` 持久化到 `loom_collab_message` 并唤醒 Worker `space_routing` 作业池（零 API 进程内后台协程，重启不丢任务）。HTTP `201` 确认消息已保存，响应中的运行列表可能尚不完整。
3. Worker 在跨租户短事务 `FOR UPDATE SKIP LOCKED` 认领后，锁外调路由模型再短事务 CAS 复核空间、消息未撤回与租约，使用确定性 `request_key` 幂等派发，且所有分支均原子 settle 租约。客户端可通过空间 SSE 的 `run.state` 事件和任务列表跟进。

消息重试使用相同的幂等键和请求内容。历史查询支持 `before_seq`、`after_seq` 和 `around_seq`。空间事件在事务提交后通知订阅者，[事件流](../app/services/spaces/streaming.py) 分批追平并定期复核成员身份。

### 环境感知与上下文

[路由器](../app/services/spaces/router.py) 先用 `should_skip_ambient_prefilter` 处理空消息、纯表情、附件和相邻话轮的简短确认，异步路由作业认领后交由 [路由执行器](../app/services/spaces/routing_executor.py) 锁外调用路由模型并统一经 [timeline.py](../app/services/spaces/timeline.py) 的 `launch_space_task_run` 幂等建 Run。例如，真人之间回复“好的”可跳过，回复 Agent 时则允许模型判断是否继续。该路径使用 1.5 秒防抖合并连续发言。

[空间黑板](../app/services/spaces/blackboard.py) 统一派生 `SpaceBlackboardSnapshot` 与 `BlackboardSnapshotOut`（[app/schemas/blackboard.py](../app/schemas/blackboard.py)），以 $O(1)$ 读取会话 `last_reply_preview` 与结构化 `topic_digest_json`（替代窗口函数扫描），复用 [群文件](../app/services/spaces/files.py) 与产物访问控制严格过滤 `READY` 且非 `INTERNAL` 文件可见性，按 `active_interrupt_kind` 精确区分 `waiting_human`、`coordinating_subagents` 与 `sleeping`，并经 [比例上下文预算器](../app/core/context_budget.py) 动态比例装填话题、任务与带 `change_summary` 的共享文件清单（溢出项折叠为导航摘要）。对外通过 `GET /api/v2/spaces/{space_id}/blackboard` 暴露结构化快照；空间运行完成更新进展摘要或归档文件后同步向空间事件流广播 `blackboard.updated`。可通过 `router_model_id`、`router_thinking_mode` 和 `router_prompt` 调整决策。

[运行上下文](../app/services/spaces/hooks.py) 从上一次有检查点的已完成运行取得消息水位，在 `resume=True` 恢复态也会增量追加挂起期间新增的群消息、文件与在途任务变化；运行完成时同步更新 `AgentSession` 的 `last_reply_seq`/`last_reply_preview`/`topic_digest_json`，并经生命周期监听器与[多租户五维记忆](memory.md)联动提炼、撤回级联失效与归档隐藏。

## 群助手与专职权限

[空间服务](../app/services/spaces/service.py) 管理成员、群助手和专职资格。每个空间有独立的群助手配置。群主或管理员可配置默认模型、思考模式、系统提示、技能、MCP 连接和审批策略。成员发言时可通过 `skill_ids` 临时选择技能。

- 专职必须在空间内启用，关联的 Agent 和委托成员均须有效。`load_runnable_space_specialists` 和 `get_runnable_space_specialist` 提供统一判定。
- 群助手的受限凭据失效时，`credential_healthy=False`。群助手跳过受限能力，保留公开技能、公共连接和沙箱能力。现任管理员可重新保存授权。
- 空间、群助手、入驻专职与 MCP 连接统一采用三档权限全序：`read_only`（只读）< `controlled_write`（人工审批）< `auto_approve`（自动审批），子层支持 `inherit`。实际生效档位按最小权限单调收紧：`min(MCP连接器上限, Agent绑定覆盖, 空间/单员解析档位[, 空间智能感知档位])`；单员审批人策略（`approval_policy`）与 `access_tier` 对称支持 `inherit` 跟随群默认策略。空间交互运行禁用 `SessionApprovalScope.ALL`。
- 工具审批（`default_approval_policy` / `approval_policy`）支持三档具体归属：`trigger_user`（仅发起人）、`space_admin`（群主与管理员）、`agent_owner`（AI员工所属人，专职按 `AgentConfig.owner_id`、内置群助手按群主判定）；当目标发起人或 AI 员工所属人不在当前群内时自动回退至群主与管理员审批。空间内待决人工中断详情（`pending_interrupt_id` 与 `/api/v2/runs/{run_id}/interrupts` 待审批列表/详情）仅向有审批权的成员开放，非审批人仅在任务列表中看到“等待审批”状态。
- 三档权限（`access_tier`）管控外部 MCP 与群持久化写操作（自动化规则、看板改单/取消、专职转交），与沙箱工作区模式（`workspace_mode`: `isolated` / `readonly`）保持解耦：`read_only` 群仍允许智能体在隔离沙箱内运行分析脚本并生成报告/表格等交付物。
- 群内 MCP 工具与内置写工具统一采用不隐藏策略：只读档位下写工具仍保持可见并附加只读提示，若模型尝试调用则在执行层直接拦截返回拒绝结果，不弹窗审批亦不执行写操作。
- `AMBIENT` 触发的外部 MCP 与内置写工具统一受空间 `ambient_access_tier`（默认 `inherit` 跟随群/单员档位，可单独收紧为 `controlled_write` 或 `read_only`）控制。

## 任务、文件与自动化

群助手可以委派子代理汇总结果，也可在看板上派发公开任务。空间禁止子代理使用 `shared` 工作区。直达专职可转交一次，目标使用自己的权限与凭据。看板操作按 `evaluate_space_run_access` 校验权限。

时间线仅发布顶层回复。任务面板通过 `SpaceRunSummaryOut.children` 展示子运行。子代理等待审批或提问时，空间待处理计数包含该事项，父任务置顶。主运行完成后，子代理的正式交付物也会归档到[群文件](../app/services/spaces/files.py)，同名文件保留版本链，沙箱通过只读 `/input` 访问。

[群自动任务](../app/services/spaces/automations.py) 的创建权限由 `automation_manage_policy` 控制。修改、启停、试跑、停止和删除限发起人、群主或管理员。任务不能绑定个人默认主控，其专属会话与人工话题隔离。调度和无人值守审批见[自动化](automations.md)。
