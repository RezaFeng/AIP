# Agent 自动化（Automations）

[文档总览](README.md) · [项目首页](../README.md) · [领域术语](../GLOSSARY.md)

自动化（**Automation**）将触发条件、目标 **Agent**、执行指令与无人值守治理策略绑定为独立可启停的工作单元，支持在对话中通过自然语言创建或在左侧「工作区 → 自动化」菜单手动配置。底层复用既有独立 Worker 的集群选主调度器与标准 `AgentSession` / `AgentRun` 执行管线，不引入额外调度中间件。

核心决策记录见 [ADR-0001](adr/0001-automation-scheduler-architecture.md) 与 [ADR-0002](adr/0002-automation-unattended-governance.md)。

## 模块边界

- `app/models/automation.py`：持久化 `yp_automation` 与 `yp_automation_dispatch` 表（仅 `app/services/automations/` 与 `app/models/` 可访问）。
- `app/services/automations/spec.py`：零数据库纯规则叶子，提供可插拔 `TriggerHandler` 注册表（`once` / `cron` / `interval` / `webhook`）、`croniter` 未来时间计算、中文调度描述、Webhook 验签与 `<webhook_payload>` 隔离渲染。
- `app/services/automations/service.py`：自动化 CRUD、配额校验、Webhook 密钥管理、常驻工具授权（**Standing Grant**）与站内运行收件箱查询。
- `app/services/automations/dispatcher.py`：集群 Leader 扫表派发、手动与 Inbound Webhook 触发、Misfire/Overlap/连续失败熔断控制，以及 `RunStateListener` / `RunContextProvider` / Agent 删除监听器。
- `app/services/automations/tool_source.py`：`AutomationToolSource` 插件，仅向人类发起的交互式主运行暴露 5 个管理工具（子代理与自动化运行自身禁用防套娃），写操作默认走 `RunInterrupt` 审批卡片确认且不向 LLM 暴露 Webhook 密钥。
- `app/api/v2/automations.py` 与 `app/schemas/automation.py`：薄路由（仅 `GET`/`POST`）与强类型契约。
- `web/src/features/automations/`：面向非开发用户的可视化日程抽屉、规则列表、运行收件箱与详情页。

## 触发器与可靠派发

- 内置 4 类可插拔触发器：`once`（一次性定时，执行完成后自动进入 `completed`）、`cron`（标准 5 段表达式 + IANA 时区，前端提供“每天/工作日/每周/每月”可视化预设）、`interval`（固定间隔）与 `webhook`（Inbound HTTP 回调，支持 Header Token 与 HMAC-SHA256 双模式、异步返回 `202` 与 `Idempotency-Key` 去重）。
- 定时触发默认跳过重叠（`previous_run_active`）；`fresh` 会话模式下的 Webhook 允许有限并发（默认最多 3 个并行 Run）；停机恢复按宽限窗（周期 5 分钟 / 一次性 24 小时）最多补跑 1 次；连续失败达到 5 次自动暂停并告警。
- 显式绑定的专职 Agent 被删除时自动暂停关联自动化（`agent_deleted`），绝不静默回退到系统默认主控。

## 无人值守治理与会话隔离

- 自动化 Run 在工具装配阶段自动裁剪 `ask_user`，并在上下文声明无人值守约束。
- 审批策略支持 `wait_approval`（默认，复用 `ApprovalPolicyStore` 提供自动化级 **Standing Grant** 常驻放行与一键撤销）、`deny_unapproved`（不挂起直接拒绝未放行写操作）与 `auto_approve`（显式全自动，服从部署 `MCP_FORCE_APPROVAL` 硬红线）。
- 会话模式支持 `fresh`（默认，每次新建隔离会话）与 `reuse`（复用自动化专属会话）；自动化产出会话默认隐藏于普通 `/chat` 侧栏，用户点开收件箱记录并发送人工追问后自动升格至日常对话列表。
