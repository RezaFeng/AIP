# Agent 自动化

[文档总览](README.md) · [架构决策 0001](adr/0001-automation-scheduler-architecture.md) · [架构决策 0002](adr/0002-automation-unattended-governance.md)

自动化把“什么时候触发、让哪个 Agent 跑、无人盯着时写工具怎么批”打包成一条可启停的规则。Loom 不额外引入 Celery 或 APScheduler 中间件，直接复用 Worker 的数据库主节点定期扫表派发，所有触发都汇入同一条运行队列。

```mermaid
flowchart LR
    T1["定时触发: once / cron / interval"] --> DEDUP["按 (automation_id, slot_key) 幂等去重"]
    T2["Webhook 回调 (Token / HMAC v2)"] --> DEDUP
    DEDUP --> GOV["无人值守策略 (自动移除提问工具)"]
    GOV --> P1["wait_approval (常驻授权)"]
    GOV --> P2["deny_unapproved (直接拒绝未授权写操作)"]
    GOV --> P3["auto_approve (仍受全局强制审批约束)"]
    P1 --> RUN["在隔离或复用会话中执行"]
    P2 --> RUN
    P3 --> RUN
    RUN --> OUT["站内收件箱 / 协作空间时间线卡片"]
```

## 四种触发方式与防重复

- `once`：一次性定时，完成后自动变为 `completed`。
- `cron`：标准 5 段表达式加 IANA 时区，支持预览未来运行时间。
- `interval`：固定间隔（默认最短 `300` 秒）。
- `webhook`：外部回调 `POST /api/v2/automations/webhooks/{webhook_key}`，支持 Header Token 或 HMAC-SHA256 双模式（强制时间戳防重放），异步返回 `202`，并用 `Idempotency-Key` 去重。

定时触发默认跳过重叠执行；`fresh` 会话模式下的 Webhook 最多允许有限并发（默认 `3` 个）。服务停机恢复后，在宽限窗内（周期任务默认 5 分钟、一次性任务 24 小时）最多补跑 1 次。连续失败达到 `5` 次会自动暂停并提醒。绑定的专职 Agent 被删时会自动暂停任务，不会偷偷换成默认主控。

## 无人值守治理与会话隔离

- 自动化运行时会自动去掉 `ask_user_question`，防止在没人守着的时候无限等回答。
- 默认策略 `wait_approval` 复用常驻授权（Standing Grant），支持一键撤销；也可改成 `deny_unapproved`（不挂起直接拒绝）或显式 `auto_approve`（仍服从部署级 `MCP_FORCE_APPROVAL`）。
- 交互式主运行可以通过对话创建和管理自动化（写操作走审批确认，绝不把 Webhook 明文密钥返回给模型）；子代理和自动化自己不能再创建自动化，防止递归套娃。
- 自动化默认使用 `fresh` 独立会话且不混入普通会话列表（需通过收件箱或 `include_automated=true` 查看），用户主动追问后才会转为普通会话。协作空间自动化归群共享作用域管理，禁止绑定个人默认主控。

## 源码与配置速查

- 路由：[app/api/v2/automations.py](../app/api/v2/automations.py)
- 领域服务：[app/services/automations/](../app/services/automations/)（`spec.py`、`service.py`、`dispatcher.py`、`tool_source.py`）
- 主要表：`loom_automation`、`loom_automation_dispatch`
- 常用配置：`AUTOMATION_MAX_PER_USER`（`20`）、`AUTOMATION_MIN_INTERVAL_SECONDS`（`300`）、`AUTOMATION_DISPATCH_POLL_SECONDS`（`5.0`）、`AUTOMATION_MAX_CONCURRENT_RUNS`（`3`）、`AUTOMATION_MAX_CONSECUTIVE_FAILURES`（`5`）
