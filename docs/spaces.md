# 多人协作空间

[文档总览](README.md) · [会话与多 Agent 编排](sessions-and-orchestration.md) · [架构决策](adr/0004-collab-space-multi-agent-architecture.md)

群聊里大家经常同时讨论几件事，如果把整个群塞进一条执行线程，所有话题会互相排队；如果在发消息的数据库事务里等大模型判断“这句话该回谁”，后面发言的人全得卡在写锁上。Loom 让成员共用一条消息时间线、任务面板和群文件，但每个话题各自拥有独立会话和排队顺序，并把需要模型判断的路由动作挪到事务外异步执行。

```mermaid
sequenceDiagram
    participant U as "群成员"
    participant A as "发消息接口"
    participant DB as "PostgreSQL (消息与任务)"
    participant W as "Worker (群路由池)"
    participant R as "路由模型"
    participant S as "群黑板与 SSE"

    U->>A: "发言 (点名 / 引用 / 普通讨论)"
    A->>DB: "写事务分配序号，立即派发能确定话题的目标"
    A->>DB: "需模型判断的目标记为 pending"
    A-->>U: "201 消息已保存"
    W->>DB: "并发安全认领 pending 路由"
    W->>R: "事务外问路由模型该谁回、归哪个话题"
    W->>DB: "复核消息未撤回后幂等创建运行"
    W->>S: "更新话题摘要并推送 blackboard.updated"
```

## 发言怎么决定谁来回

系统只看请求字段 `mention_agent_ids`、`mention_user_ids` 和 `mention_space_assistant`，正文里手打的 `@` 字符不会触发点名：

| 发言方式 | 处理方式 |
| --- | --- |
| 显式点名群助手或专职 Agent | 可以一次点多个目标，逐个确定话题。 |
| 只点名真人 | 不触发 Agent 响应。 |
| `mention_only` 模式下没点名 Agent | 保持安静，就算引用了 AI 历史发言也不触发。 |
| `smart_assist` 模式下引用未撤回的 Agent 发言 | 续接原话题；原专职已停用、移出或委托人失效时阻止转派。 |
| `smart_assist` 模式下其他普通发言 | 先过预筛（跳过空消息、纯表情和简短确认），再异步走环境感知路由，最多选一个响应者。 |

收到 `201` 只说明消息已经落盘，异步路由派发的任务可能稍后通过空间 SSE 的 `run.state` 和任务列表出现。

## 群黑板与上下文水位

群黑板直接读取会话的最新回复预览、结构化话题摘要、在途任务状态和 `READY` 非内部文件列表，按上下文预算动态装填（超出的折叠成导航提示），同时通过 `GET /api/v2/spaces/{space_id}/blackboard` 提供给前端。增量上下文以上一次带有效检查点的已完成运行作为水位线；恢复态也会补上挂起期间新出现的群消息和文件变化。

## 群助手与权限控制

- **独立群助手**：每个空间自带一条群助手配置，可设置模型、提示词、技能、MCP 连接和审批策略。成员发言时也能用 `skill_ids` 临时指定技能。若群助手的受限凭据失效，会自动跳过受限能力，保留公共连接和沙箱能力，管理员重新授权即可恢复。
- **三档权限收紧**：空间、群助手、入驻专职和 MCP 连接统一使用 `read_only` < `controlled_write` < `auto_approve`（子层可选 `inherit`），实际权限取各层最低值。只读档位下写工具仍保持可见并提示只读，模型真调用时在执行前直接拒绝，不影响在隔离沙箱里跑脚本生成报告。
- **审批归属**：支持 `trigger_user`（发起人）、`space_admin`（群主与管理员）和 `agent_owner`（AI 员工所属人，不在群内时回退给管理员）。待审批详情仅对有审批权的成员可见，协作空间交互运行禁用“全部放行”。
- **环境感知单独收紧**：无点名主动响应默认跟随群或单员档位，也可以通过 `ambient_access_tier` 单独收紧到只读或人工审批。

## 任务、群文件与自动任务

时间线只展示顶层回复，子代理的进度和待审批事项展示在任务面板的父任务下（协作空间禁止子代理用 `shared` 工作区）。主运行完成后，子代理产出的正式文件也会归档进群文件版本链。群自动任务不能绑定个人默认主控，其专属会话与人工话题隔离，生命周期卡片直接发到群时间线。

## 源码与配置速查

- 服务模块：[app/services/spaces/](../app/services/spaces/)（`timeline.py`、`router.py`、`routing_executor.py`、`blackboard.py`、`service.py`、`files.py`、`automations.py`、`hooks.py`、`streaming.py`）
- 主要表：`loom_collab_space`、`loom_collab_space_member`、`loom_collab_space_agent`、`loom_collab_message`、`loom_collab_file`
