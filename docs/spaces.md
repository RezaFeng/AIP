# 多人协作空间

[文档总览](README.md) · [架构决策](adr/0004-collab-space-multi-agent-architecture.md) · [运行与委派](runs-and-sessions.md)

成员共享时间线、任务面板和群文件。每个话题使用独立会话，同一话题按线程排队。个人会话列表不展示空间话题。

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
2. 需要模型判断空闲话题归属的目标在提交后由 `schedule_explicit_space_routing` 并行处理。HTTP `201` 确认消息已保存，响应中的运行列表可能尚不完整。
3. 后台派发前重新检查空间、消息和候选话题。消息已撤回或空间已归档时停止派发。后续普通发言不会取消显式点名。客户端可通过空间 SSE 的 `run.state` 事件和任务列表跟进。

消息重试使用相同的幂等键和请求内容。历史查询支持 `before_seq`、`after_seq` 和 `around_seq`。空间事件在事务提交后通知订阅者，[事件流](../app/services/spaces/streaming.py) 分批追平并定期复核成员身份。

### 环境感知与上下文

[路由器](../app/services/spaces/router.py) 先用 `should_skip_ambient_prefilter` 处理空消息、纯表情、附件和相邻话轮的简短确认。例如，真人之间回复“好的”可跳过，回复 Agent 时则允许模型判断是否继续。该路径使用 1.5 秒防抖合并连续发言。

`SpaceBlackboardSnapshot` 从可运行专职、话题、在途任务、最新进展和共享文件构造候选集。路由器将历史消息与当前发言分开，只接受候选集中的 `target_ref`，派发前复核目标和待审批状态。可通过 `router_model_id`、`router_thinking_mode` 和 `router_prompt` 调整决策。

[运行上下文](../app/services/spaces/hooks.py) 从上一次有检查点的已完成运行取得消息水位。失败、超时和取消不会推进水位。预算不足时保留最近的发言，按时间顺序提供给模型。

## 群助手与专职权限

[空间服务](../app/services/spaces/service.py) 管理成员、群助手和专职资格。每个空间有独立的群助手配置。群主或管理员可配置默认模型、思考模式、系统提示、技能、MCP 连接和审批策略。成员发言时可通过 `skill_ids` 临时选择技能。

- 专职必须在空间内启用，关联的 Agent 和委托成员均须有效。`load_runnable_space_specialists` 和 `get_runnable_space_specialist` 提供统一判定。
- 群助手的受限凭据失效时，`credential_healthy=False`。群助手跳过受限能力，保留公开技能、公共连接和沙箱能力。现任管理员可重新保存授权。
- 外部 MCP 写操作受 `access_tier` 和 `approval_policy` 约束。审批人可为触发者、空间管理员或 Agent 所有者。空间交互运行禁用 `SessionApprovalScope.ALL`。
- `AMBIENT` 触发的主运行及子代理只能读取外部 MCP。看板隐藏改单和取消工具，自动化工具仅开放 `list_automations`。

## 任务、文件与自动化

群助手可以委派子代理汇总结果，也可在看板上派发公开任务。空间禁止子代理使用 `shared` 工作区。直达专职可转交一次，目标使用自己的权限与凭据。看板操作按 `evaluate_space_run_access` 校验权限。

时间线仅发布顶层回复。任务面板通过 `SpaceRunSummaryOut.children` 展示子运行。子代理等待审批或提问时，空间待处理计数包含该事项，父任务置顶。主运行完成后，子代理的正式交付物也会归档到[群文件](../app/services/spaces/files.py)，同名文件保留版本链，沙箱通过只读 `/input` 访问。

[群自动任务](../app/services/spaces/automations.py) 的创建权限由 `automation_manage_policy` 控制。修改、启停、试跑、停止和删除限发起人、群主或管理员。任务不能绑定个人默认主控，其专属会话与人工话题隔离。调度和无人值守审批见[自动化](automations.md)。
