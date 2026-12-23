# 会话与多 Agent 编排

[文档总览](README.md) · [运行内核与分布式 Worker](runtime-and-worker.md) · [沙箱与工作区架构](sandbox-and-workspace.md)

会话域（[app/services/sessions/](../app/services/sessions/)）承载多轮对话持久化、弹性子代理监督树、反应式收件箱、同伴转交、协作黑板与会话原地回退。HTTP 入口见 [app/api/v2/sessions.py](../app/api/v2/sessions.py)。

## 三类多 Agent 协作拓扑

```mermaid
flowchart TD
    USER["用户 / 空间话题消息"] --> ROOT["主控 Agent (depth=0)"]

    subgraph Tree["1. 有界监督树委派 (delegation.py / subagent_tools.py)"]
        ROOT -->|"delegate_to_agent (isolated 默认)"| C1["子代理 A (depth=1)"]
        ROOT -->|"delegate_to_agent (model_tier / output_schema)"| C2["子代理 B (depth=1)"]
        C1 -->|"depth < MAX_DELEGATION_DEPTH (2)"| G1["孙代理 (depth=2)"]
    end

    subgraph Handoff["2. 同伴转交 (HandoffToolSource)"]
        ROOT -->|"handoff_to_agent"| PEER["目标专职 Agent (继承并接管在途监督树)"]
    end

    subgraph Board["3. 台前工作区任务看板 (WorkspaceTaskToolSource)"]
        ROOT -->|"dispatch_workspace_task (notify_on_complete)"| T1["独立公开会话任务"]
    end
```

- **弹性委派与公平排队**：`delegate_to_agent` 不设单波次工具参数硬上限，可一次派发任意批次任务并支持 `wait="all"`、`wait="any"` 或 `background=True`。`MAX_DELEGATION_DEPTH` 默认 `2`（范围 `1..5`）；`MAX_PARALLEL_SUBAGENTS`、`MAX_SUBAGENTS_PER_TURN` 与 `MAX_SUBAGENTS_PER_SESSION_WINDOW` 均默认留空，交由 `DatabaseRunQueue` 公平分配槽位（显式设置为正整数时生效，设为 `0` 禁止派生）。
- **子代理能力直通与结构化输出**：委派任务支持 `model_tier` 分档（`fast` / `reasoning` / `inherit`）、`input_artifact_ids` 跨子代理产物直通、`output_schema` 结构化结果校验以及 `FileDeliveryIn` 隔离文件交付。最终回复超过 `16,000` 字符时自动无损持久化为正式交付物。
- **同伴转交**：`handoff_to_agent` 创建来源链（`handoff_from_run_id`）并以最高调度层（tier `0`）认领执行；同时通过 `transfer_supervised_runs_on_handoff` 与 `transfer_pending_delivery_targets` 无损迁移在途子代理监督树与待交付目标。
- **台前任务看板**：个人工作区主控与群助手共享 `list_workspace_tasks`、`dispatch_workspace_task`、`update_queued_workspace_task` 与 `cancel_workspace_task`，支持在公开独立会话中推进任务并通过 `notify_on_complete` 回传结果。

## 反应式收件箱与防死锁唤醒

```mermaid
sequenceDiagram
    participant P as "父运行 (Main Run)"
    participant DB as "PostgreSQL (Run / Interrupt / Inbox)"
    participant W as "Worker (run + session_inbox 池)"
    participant C as "子运行 (Child Run)"

    P->>DB: "创建子运行 + wait_dependencies (无环 DAG 校验)"
    P->>DB: "写入 RunInterrupt(delegation) 并释放 Worker 槽位"
    W->>C: "跨 Worker 公平认领执行"
    opt "子运行需人工审批或提问"
        C->>DB: "写入 pending RunInterrupt 并向上冒泡提醒"
    end
    C->>DB: "完成 / 失败，向 SessionInboxEvent 入队通知"
    W->>DB: "session_inbox 作业池批量认领到期事件"
    W->>DB: "CAS 恢复父运行并注入结构化汇总"
    W->>P: "继续推理并聚合最终回复 / 文件"
```

- **无环等待依赖**：[app/services/sessions/delegation.py](../app/services/sessions/delegation.py) 的 `validate_wait_dependencies_acyclic` 校验子代理间等待依赖严格无环，杜绝互等死锁。
- **批量唤醒与防竞态取消**：[app/services/sessions/inbox.py](../app/services/sessions/inbox.py) 将多个并发完成事件批量聚合为单次唤醒，避免惊群重跑。会话取消（`POST /api/v2/sessions/{session_id}/cancel`）通过递增取消纪元与 [app/services/runtime/supervision.py](../app/services/runtime/supervision.py) 级联取消整棵监督树并清空未消费收件箱，杜绝在途派生逃逸。
- **子代理独立追问**：前端可通过 `GET /api/v2/sessions/{session_id}/subagents` 浏览子代理线程详情，并通过 `POST /api/v2/sessions/{session_id}/subagents/{thread_id}/runs` 直接在对应子线程发起新一轮对话。

## 黑板、消息分页与原地回退

- **派生协作黑板**：[app/services/sessions/blackboard.py](../app/services/sessions/blackboard.py) 聚合当前会话或项目的在途任务、等待审批事项、共享文件摘要与挂载路径，经 `GET /api/v2/sessions/{session_id}/blackboard` 暴露给前端，并按 `8%` 比例预算注入模型上下文。
- **幂等提交与原地回退**：`POST /api/v2/sessions/{session_id}/runs` 强制携带 `Idempotency-Key` 防止重试重复建单；历史消息经 `GET /api/v2/sessions/{session_id}/messages` 游标分页读取。个人会话支持 `POST /api/v2/sessions/{session_id}/rewind` 原地回退至指定轮次之前的闭合检查点，安全裁剪后续消息并恢复上下文状态。
