# Agent 自动化（Automations）

[文档总览](README.md) · [项目首页](../README.md)

自动化（**Automation**）将触发条件、目标 **Agent**、执行指令与无人值守治理策略绑定为独立可启停的工作单元，支持在交互式对话中经自然语言受控创建，或由外部前端客户端（如 `nashu-aip`）调用 V2 API 可视化配置。底层复用既有独立 Worker 的集群选主调度器与标准 `AgentSession` / `AgentRun` 执行管线，不引入额外调度中间件。

核心决策记录见 [ADR-0001](adr/0001-automation-scheduler-architecture.md) 与 [ADR-0002](adr/0002-automation-unattended-governance.md)。

```mermaid
flowchart LR
    T1["once / cron / interval (Leader 定时扫表)"] --> SLOT["(automation_id, slot_key) v1 幂等去重"]
    T2["Inbound Webhook (Token / HMAC v2)"] --> SLOT
    SLOT --> GOV["无人值守治理 (剥离 AskUser)"]
    GOV --> P1["wait_approval (Standing Grant 常驻放行)"]
    GOV --> P2["deny_unapproved (拒绝未放行写操作)"]
    GOV --> P3["auto_approve (仍受 force_approval 约束)"]
    P1 --> RUN["AgentRun (fresh / reuse 专属会话)"]
    P2 --> RUN
    P3 --> RUN
    RUN --> OUT["站内收件箱 / 空间时间线播报"]
```

## 1. 模块边界

- `app/models/automation.py`：持久化 `loom_automation` 与 `loom_automation_dispatch` 表（仅 `app/services/automations/` 与 `app/models/` 可访问）。
- `app/services/automations/spec.py`：零数据库纯规则叶子，提供 `once` / `cron` / `interval` / `webhook` 规范校验、`croniter` 未来时间计算、中文调度描述与 Webhook 验签（含强制时间戳防重放）。
- `app/services/automations/service.py`：基于统一 `_AutomationScope` 核心的个人与协作空间自动化 CRUD、配额校验、Webhook 密钥轮换与清理、常驻工具授权（**Standing Grant**）与站内运行收件箱查询。
- `app/services/automations/dispatcher.py`：集群 Leader 扫表派发、手动与 Inbound Webhook 触发、Misfire / Overlap / 连续失败熔断控制，以及 `RunStateListener` / `RunContextProvider` / Agent 删除监听器（含协作空间 `space_run_created` 唤醒与全状态播报）。
- `app/services/automations/tool_source.py`：`AutomationToolSource` 插件，向个人会话与协作空间（经 `SpaceAutomationToolBridge`）的人类交互式主运行暴露 5 个管理工具（子代理与自动化运行自身禁用防递归；协作空间无 `@` 的 `RunTriggerSource.AMBIENT` 主动感知运行仅暴露只读 `list_automations`），写操作默认走 `RunInterrupt` 审批确认且永不向模型暴露 Webhook 明文密钥。
- `app/api/v2/automations.py` 与 `app/schemas/automation.py`：薄路由（仅 `GET` / `POST`）与强类型契约。

## 2. 触发器与可靠派发

- 内置 4 类可插拔触发器：`once`（一次性定时，完成后自动进入 `completed`）、`cron`（标准 5 段表达式 + IANA 时区，支持 `POST /api/v2/automations/schedule-preview` 预览未来触发时间）、`interval`（固定间隔）与 `webhook`（Inbound HTTP 回调 `POST /api/v2/automations/webhooks/{webhook_key}`，支持 Header Token 与 HMAC-SHA256 双模式、异步返回 `202` 与 `Idempotency-Key` 去重）。
- 定时触发默认跳过重叠（`previous_run_active`）；`fresh` 会话模式下的 Webhook 允许有限并发（默认最多 `AUTOMATION_MAX_CONCURRENT_RUNS=3` 个并行 Run）；停机恢复按宽限窗（周期默认 5 分钟 / 一次性 24 小时）最多补跑 1 次；连续失败达到 `AUTOMATION_MAX_CONSECUTIVE_FAILURES=5` 自动暂停并告警。
- 显式绑定的专职 Agent 被删除时自动暂停关联自动化（`agent_deleted`），绝不静默回退到系统默认主控。

## 3. 无人值守治理与会话隔离

- 自动化 Run 在工具装配阶段自动剥离 `ask_user_question`（原生 `AskUser`），并在上下文声明无人值守约束。
- 审批策略支持：
  - `wait_approval`（默认，复用 `ApprovalPolicyStore` 提供自动化级 **Standing Grant** 常驻放行及 `POST /api/v2/automations/{automation_id}/standing-grants/revoke` 撤销）；
  - `deny_unapproved`（不挂起直接拒绝未放行写操作）；
  - `auto_approve`（显式全自动，仍服从部署级 `MCP_FORCE_APPROVAL` 硬红线）。
- 会话模式支持 `fresh`（默认，每次新建隔离会话）与 `reuse`（复用自动化专属会话）；自动化产出会话默认不出现在普通会话列表（需 `include_automated=true` 或经收件箱 `/api/v2/automations/inbox` 访问），用户人工追问后自动升格为日常会话。
- **个人与协作空间双作用域治理**：协作空间自动化（`/api/v2/spaces/{space_id}/automations*`）归属空间共享作用域，创建权限由空间 `automation_manage_policy`（`all_members` / `admins_only`）控制，单条修改、启停、试跑、停止在途运行（`/cancel-run`）与删除仅允许**任务发起人、空间群主或空间管理员**操作；禁止绑定个人默认 `Leader Agent`（留空使用内置 `群助手`，或绑定已启用且委托人账号有效的入驻专职 Agent）；全状态生命周期以 `AUTOMATION` 卡片播报至群时间线，且自动化专属会话（`automation_id IS NOT NULL`）禁止被群内人工对话直接续接。
