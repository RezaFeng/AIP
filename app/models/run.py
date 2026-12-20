# -*- coding: utf-8 -*-

from datetime import datetime
from decimal import Decimal

from sqlalchemy import BigInteger, Boolean, Index, Integer, JSON, Numeric, String, Text, UniqueConstraint, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionPhase
from app.core.settings import RunRuntimeSettings
from app.models.base import CustomBaseModel, ShanghaiDateTime


class AgentRun(CustomBaseModel):
    __table_name__ = "agent_run"
    __table_args__ = (
        UniqueConstraint("owner_id", "request_key", name="uq_yp_agent_run_owner_request_key"),
        UniqueConstraint("active_thread_id", name="uq_yp_agent_run_active_thread_id"),
        Index("ix_yp_agent_run_session_parent_created", "session_id", "parent_run_id", "create_time", "id"),
        Index("ix_yp_agent_run_session_thread_created", "session_id", "thread_id", "create_time", "id"),
        Index("ix_yp_agent_run_parent_state", "parent_run_id", "state"),
        Index("ix_yp_agent_run_created_id", "create_time", "id"),
        Index("ix_yp_agent_run_state_created_id", "state", "create_time", "id"),
        Index("ix_yp_agent_run_state_lease_expires", "state", "lease_expires_at"),
        Index("ix_yp_agent_run_state_worker_id", "state", "worker_id"),
        Index("ix_yp_agent_run_state_queue_expires", "state", "queue_expires_at"),
        Index("ix_yp_agent_run_space_state_created", "space_id", "parent_run_id", "state", "create_time"),
        Index(
            "ix_yp_agent_run_active_queue",
            "state",
            "create_time",
            "id",
            sqlite_where=text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
            postgresql_where=text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
        ),
        {
            "comment": "智能体运行任务表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="运行 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    org_unit_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="运行发起时所属主组织节点 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="运行所属用户 ID")
    agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="关联智能体 ID")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联会话 ID")
    parent_run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="发起委派的父运行 ID")
    trace_id: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True, comment="W3C 分布式追踪 Trace ID（主子运行自动继承）")
    trigger_source: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="user",
        server_default="user",
        comment="运行发起源：user 主会话输入、delegation 主控委派、user_direct 用户直聊子代理、ambient 智能感知、handoff 受控转交",
    )
    execution_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="sync",
        server_default="sync",
        comment="执行编排模式：sync（随父轮次同步）或 background（独立后台异步）",
    )
    display_name: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="运行时展示名称（如子代理任务或角色名）")
    agent_config_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="提交时智能体配置版本")
    agent_system_prompt: Mapped[str | None] = mapped_column(Text, nullable=True, comment="提交时系统指令快照")
    agent_temperature: Mapped[Decimal | None] = mapped_column(Numeric(3, 2), nullable=True, comment="提交时生成温度快照")
    agent_max_output_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="提交时最大输出 Token 数快照")
    task_list: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="运行期动态任务清单最新快照")
    model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="运行时模型 ID")
    agent_thinking_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=ModelThinkingMode.AUTO,
        server_default=ModelThinkingMode.AUTO,
        comment="提交时模型思考模式快照",
    )
    agent_builtin_capabilities: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        comment="提交时固定的平台内置能力快照",
    )
    mentioned_agent_ids: Mapped[list[int]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="用户本轮显式 @ 指定的专职智能体 ID 列表",
    )
    workspace_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=AgentWorkspaceMode.SHARED.value,
        server_default=AgentWorkspaceMode.SHARED.value,
        comment="子代理或运行工作区权限与隔离模式（shared/readonly/isolated）",
    )
    pending_steering_messages: Mapped[list[dict]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="运行期间用户追加的待注入引导消息队列",
    )
    model_timeout_seconds: Mapped[int | None] = mapped_column(
        Integer().evaluates_none(),
        nullable=True,
        default=RunRuntimeSettings().agent_default_model_timeout_seconds,
        comment="单次模型生成超时秒数，空值不设置平台倒计时",
    )
    tool_timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=RunRuntimeSettings().agent_default_tool_timeout_seconds,
        comment="单次工具执行超时秒数",
    )
    max_queue_wait_seconds: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="排队等待最长秒数")
    queue_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, index=True, comment="排队等待截止时间")
    model_call_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="已开始的模型调用次数")
    reported_total_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="本次运行上游已报告的总 Token 数")
    reported_input_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="本次运行上游已报告的输入 Token 数")
    reported_cached_input_tokens: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="本次运行上游已报告的缓存命中输入 Token 数",
    )
    reported_output_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="本次运行上游已报告的输出 Token 数")
    reported_reasoning_tokens: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="本次运行上游已报告的推理思考 Token 数",
    )
    require_mcp_approval: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="本轮使用者要求所有 MCP 调用均审批")
    tool_call_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="已开始的工具调用次数")
    root_max_total_actions: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="根任务累计动作上限（含工具与子代理派发；空值表示不设限）",
    )
    root_max_model_calls: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="根任务累计模型调用次数上限（空值表示不设限）",
    )
    root_max_total_tokens: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
        comment="根任务累计 Token 预算上限（空值表示不设限）",
    )
    root_max_pending_unknown_model_ops: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="根任务待核对 UNKNOWN 模型调用数量背压上限（空值采用系统默认）",
    )
    root_settled_actions: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已结算动作总数（含工具与子代理派发）",
    )
    root_settled_subagent_spawns: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已结算子代理派发次数",
    )
    root_settled_model_calls: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已结算模型调用次数",
    )
    root_settled_total_tokens: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已结算总 Token 数",
    )
    root_settled_steps: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已结算推理步骤数",
    )
    root_reserved_actions: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务在途预留动作数",
    )
    root_reserved_model_calls: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务在途预留模型调用次数",
    )
    root_reserved_tokens: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务在途预留 Token 数",
    )
    root_unknown_actions: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务待核对 UNKNOWN 动作数",
    )
    root_unknown_model_calls: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务待核对 UNKNOWN 模型调用次数",
    )
    root_unknown_tokens: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务待核对 UNKNOWN 模型调用预留 Token 数",
    )
    root_unknown_model_ops_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务待核对 UNKNOWN 模型调用笔数",
    )
    root_written_off_model_calls: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已人工核销的模型调用次数",
    )
    root_written_off_tokens: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务已人工核销的 Token 数",
    )
    root_budget_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="根任务预算账本并发更新版本号（与运行业务 version 解耦）",
    )
    thread_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="检查点线程 ID")
    active_thread_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="未结束运行占用的检查点线程 ID")
    request_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="用户提交幂等键")
    ag_ui_run_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="标准 AG-UI 请求指定的首轮协议运行 ID")
    state: Mapped[str] = mapped_column(String(32), nullable=False, comment="运行状态")
    execution_phase: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=RunExecutionPhase.QUEUED.value,
        server_default=RunExecutionPhase.QUEUED.value,
        comment="细粒度执行阶段投影（queued/preparing/thinking/tool_executing/compacting/waiting_human/waiting_subagents/sleeping/finishing/terminal）",
    )
    active_interrupt_kind: Mapped[str | None] = mapped_column(
        String(24),
        nullable=True,
        comment="当前活跃中断类型投影；非中断态为空",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="并发更新版本号")
    worker_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
        comment="当前持有执行权的 Worker 实例 ID（关联 yp_run_worker_heartbeat.id）",
    )
    lease_epoch: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="单调递增的运行执行世代号（每次认领、恢复或故障转移接管原子 +1，作为统一 CAS 写围栏）",
    )
    recovery_attempt: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="因持有者 Worker 失联触发的断点续跑故障转移累计次数",
    )
    cancel_deadline_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="进入 cancel_requested 后的受控清理宽限截止时间",
    )
    cancel_epoch: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="运行创建时继承的作用域取消世代号（早于会话当前 cancel_epoch 的迟到交付自动静默）",
    )
    delivery_target_session_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
        comment="异步子任务与受控转交的显式结果投递目标会话 ID；空值回退所属 session_id",
    )
    wait_dependency_ids: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="当前运行显式等待依赖的上游运行 ID 列表（多等待 DAG，创建时拒绝成环）",
    )
    lease_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="执行器租约令牌")
    lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="执行器租约到期时间")
    heartbeat_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="执行器最近心跳时间")
    checkpoint_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="最近持久化检查点 ID")
    failure_code: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="脱敏运行故障类别")
    started_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="运行首次进入执行态（running）的时间")
    finished_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="运行进入终态的时间")
    automation_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="触发本次运行的自动化规则 ID；空值表示交互式运行")
    automation_approval_policy: Mapped[str | None] = mapped_column(
        String(24),
        nullable=True,
        comment="自动化运行提交时固定的审批策略快照（wait_approval / deny_unapproved / auto_approve）",
    )
    space_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="所属协作空间 ID；空值表示个人会话或独立运行")
    project_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="提交时冻结的所属项目工作区 ID；空值表示非项目工作区运行")
    project_instructions: Mapped[str | None] = mapped_column(Text, nullable=True, comment="提交时冻结的项目工作区指令快照")
    triggered_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="协作空间内发起本次唤醒的用户 ID")
    credential_actor_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="执行连接器与工具快照时使用的凭据主体用户 ID")
    trigger_message_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="触发本次运行的空间消息单调序号")
    handoff_from_run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="触发本轮受控转交的来源运行 ID；空值表示非转交运行")
    handoff_reason: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="专职智能体发起受控转交的原因说明")


class AgentRunEvent(CustomBaseModel):
    __table_name__ = "agent_run_event"
    __table_args__ = (
        UniqueConstraint("run_id", "sequence", name="uq_yp_agent_run_event_run_sequence"),
        Index("ix_run_event_run_type_state_seq", "run_id", "event_type", "state", "sequence"),
        Index("ix_run_event_run_call_type_seq", "run_id", "tool_call_id", "event_type", "sequence"),
        Index("ix_run_event_run_ag_ui_seq", "run_id", "ag_ui_seq"),
        {
            "comment": "智能体运行事件表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    sequence: Mapped[int] = mapped_column(Integer, nullable=False, comment="运行内单调事件序号")
    protocol_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="事件协议版本")
    event_type: Mapped[str] = mapped_column(String(32), nullable=False, comment="事件类型")
    state: Mapped[str] = mapped_column(String(32), nullable=False, comment="事件发生后的运行状态")
    failure_code: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="脱敏运行故障类别")
    content: Mapped[str | None] = mapped_column(Text, nullable=True, comment="可公开的模型文本增量")
    tool_call_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="服务端生成的工具调用关联 ID")
    tool_name: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="已授权工具名称")
    details: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
        comment="公开事件的版本化结构数据（工具入参与输出均经脱敏和截断，不含明文凭据或私有思考）",
    )
    artifact_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="已发布生成产物 ID")
    ag_ui_seq: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="标准 AG-UI 协议帧块末尾序号（空值表示历史逐行协议事件或非 AG-UI 内部事件）",
    )
    ag_ui_chunks: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
        comment='折叠增量块切片元数据，格式 {"start": 起始帧序号, "lens": [分片字符长度, ...]}',
    )


class AgentRunEventSequence(CustomBaseModel):
    __table_name__ = "agent_run_event_seq"
    __table_args__ = (
        {
            "comment": "智能体运行事件序号表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    run_id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="所属运行 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    latest_seq: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="最新已分配事件序号")


class AgentRunMessage(CustomBaseModel):
    __table_name__ = "agent_run_message"
    __table_args__ = (
        UniqueConstraint("run_id", "role", name="uq_yp_agent_run_message_run_role"),
        {
            "comment": "智能体运行可见消息表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="消息所属用户 ID")
    role: Mapped[str] = mapped_column(String(16), nullable=False, comment="消息角色：user 或 assistant")
    ag_ui_message_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="公开 AG-UI 消息 ID，用于完整历史一致性校验")
    content: Mapped[str] = mapped_column(Text, nullable=False, comment="用户输入或最终可见回答")


class AgentMessageAttachment(CustomBaseModel):
    __table_name__ = "agent_message_attachment"
    __table_args__ = (
        UniqueConstraint("message_id", "artifact_id", name="uq_yp_agent_message_attachment_message_artifact"),
        UniqueConstraint("message_id", "position", name="uq_yp_agent_message_attachment_message_position"),
        Index("ix_yp_agent_message_attachment_artifact_id", "artifact_id"),
        {
            "comment": "会话用户消息的上传文件引用",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    message_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属消息 ID")
    artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="上传文件 ID")
    position: Mapped[int] = mapped_column(Integer, nullable=False, comment="消息内展示顺序")
    filename: Mapped[str] = mapped_column(String(255), nullable=False, comment="提交时文件名快照")
    media_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="提交时文件类型快照")
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="提交时文件大小快照")
    included_in_context: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否将文本内容送入本轮模型上下文")


class RunInterrupt(CustomBaseModel):
    __table_name__ = "run_interrupt"
    __table_args__ = (
        UniqueConstraint("run_id", "checkpoint_id", name="uq_yp_run_interrupt_run_checkpoint"),
        Index("ix_yp_run_interrupt_state_kind_created", "state", "kind", "create_time"),
        Index("ix_yp_run_interrupt_state_expires", "state", "expires_at"),
        Index(
            "ix_yp_run_interrupt_pending_resume",
            "kind",
            "resume_at",
            sqlite_where=text("state = 'pending' AND is_deleted = 0"),
            postgresql_where=text("state = 'pending' AND is_deleted = 0"),
        ),
        Index(
            "ix_yp_run_interrupt_pending_corr",
            "tenant_id",
            "correlation_key",
            sqlite_where=text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
        ),
        {
            "comment": "运行人工中断请求表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="中断请求 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="中断所属用户 ID")
    checkpoint_id: Mapped[str] = mapped_column(String(128), nullable=False, comment="中断对应的检查点 ID")
    ag_ui_run_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="中断恢复请求的新 AG-UI 协议运行 ID")
    kind: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=InterruptKind.TOOL_APPROVAL,
        server_default=InterruptKind.TOOL_APPROVAL,
        comment="中断类型",
    )
    payload: Mapped[dict] = mapped_column(JSON, nullable=False, comment="按中断类型存储的结构化上下文载荷")
    resolution: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="用户提交的结构化处置结果")
    state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=InterruptState.PENDING,
        comment="中断状态：pending、resolved、cancelled 或 expired",
    )
    expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="中断到期时间，空值表示等待用户决定")
    resume_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="定时唤醒中断的计划恢复时间；非定时中断为空")
    correlation_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="外部事件中断的关联匹配键；非外部事件中断为空")
    resolved_by: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="作出处置决定的用户 ID")
    resolved_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="中断处置时间")


class RunWorkerHeartbeat(CustomBaseModel):
    """记录一次 worker 启动周期的最后存活时间与负载水位。"""

    __table_name__ = "run_worker_heartbeat"
    __tenant_scope__ = "global"
    __table_args__ = (
        Index("ix_yp_worker_hb_stopped_last_seen", "stopped_at", "last_seen_at"),
        {
            "comment": "运行执行器心跳表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="执行器启动实例 ID")
    started_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="执行器启动时间")
    last_seen_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, index=True, comment="最近心跳时间")
    stopped_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="正常退出时间")
    hostname: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="执行器所在主机或容器名")
    max_concurrency: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="执行器运行并发上限")
    active_runs: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="当前正在执行的运行数")
    draining: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否处于优雅排空停止接新状态")


class DistributedLease(CustomBaseModel):
    """多实例集群选主与分片运维通用分布式租约表。"""

    __table_name__ = "distributed_lease"
    __tenant_scope__ = "global"
    __table_args__ = (
        {
            "comment": "多实例集群分布式租约表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    lease_key: Mapped[str] = mapped_column(String(64), primary_key=True, comment="分布式租约键")
    holder_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="当前持有租约的实例 ID")
    acquired_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="租约获取时间")
    expires_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, index=True, comment="租约到期时间")


class RunStepSnapshot(CustomBaseModel):
    """单库 ACID 运行步骤快照表（取代双库检查点，与 AgentRun / RunInterrupt / Span 同事务提交）。"""

    __table_name__ = "run_step_snapshot"
    __table_args__ = (
        Index("ix_yp_run_step_snapshot_thread_created_id", "thread_id", "create_time", "id"),
        Index("ix_yp_run_step_snapshot_run_step", "run_id", "step_index"),
        {
            "comment": "智能体运行单库事务步骤快照表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(64), primary_key=True, comment="步骤快照 ID（即检查点 ID）")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    thread_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True, comment="所属对话或运行线程 ID")
    run_id: Mapped[str] = mapped_column(String(64), nullable=False, index=True, comment="所属运行 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="快照所属用户 ID")
    parent_checkpoint_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="前驱步骤快照 ID")
    node_name: Mapped[str] = mapped_column(String(32), nullable=False, comment="产出该快照的运行节点名")
    step_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="运行内单调步骤序号")
    messages_json: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Pydantic AI ModelMessagesTypeAdapter 序列化的完整消息历史 JSON",
    )
    message_refs_json: Mapped[list[int] | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="分块消息历史引用序号列表（空值表示旧全量 messages_json 快照）",
    )
    state_json: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        comment="步骤运行状态快照（摘要、延迟工具、技能状态、任务清单与防死循环状态）",
    )
    pending_interrupt_json: Mapped[dict | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="待恢复中断结构化载荷（非空表示运行挂起于此检查点）",
    )
    metadata_json: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
        comment="步骤快照扩展元信息",
    )


class ThreadMessageChunk(CustomBaseModel):
    """线程消息历史追加分块表（与 RunStepSnapshot.message_refs_json 配合消除 O(N^2) 写放大）。"""

    __table_name__ = "thread_message_chunk"
    __tenant_scope__ = "strict"
    __table_args__ = (
        UniqueConstraint("tenant_id", "thread_id", "chunk_seq", name="uq_yp_thread_message_chunk_seq"),
        Index("ix_yp_thread_message_chunk_thread_seq", "thread_id", "chunk_seq"),
        {
            "comment": "线程消息历史追加分块表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    thread_id: Mapped[str] = mapped_column(String(128), nullable=False, comment="所属对话或运行线程 ID")
    chunk_seq: Mapped[int] = mapped_column(Integer, nullable=False, comment="线程内单调递增消息分块序号")
    run_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True, comment="写入该消息分块的运行 ID")
    message_json: Mapped[str] = mapped_column(Text, nullable=False, comment="序列化后的单条或批次 Pydantic AI 消息 JSON")
    byte_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="消息分块 UTF-8 字节大小")
    content_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="消息分块内容 SHA-256 摘要")


class RunToolAction(CustomBaseModel):
    """有副作用工具操作台账：以 (tenant_id, run_id, committed_step_id, step_seq) 唯一约束并驱动五边界状态机与逐项恢复。"""

    __table_name__ = "run_tool_action"
    __tenant_scope__ = "strict"
    __enable_auto_id__ = False
    __table_args__ = (
        UniqueConstraint(
            "tenant_id",
            "run_id",
            "committed_step_id",
            "step_seq",
            name="uq_yp_run_tool_action_step_seq",
        ),
        Index("ix_yp_run_tool_action_run_step", "run_id", "committed_step_id", "step_seq"),
        Index("ix_yp_run_tool_action_tenant_state", "tenant_id", "state", "update_time"),
        Index("ix_yp_run_tool_action_run_call", "run_id", "tool_call_id"),
        {
            "comment": "有副作用工具操作记录表",
        },
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="稳定业务操作记录 ID（幂等键）")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    committed_step_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="已提交计划步骤快照 ID")
    step_seq: Mapped[int] = mapped_column(Integer, nullable=False, comment="计划步骤内动作序号（区分同参多次有意动作）")
    tool_call_id: Mapped[str] = mapped_column(String(128), nullable=False, comment="模型工具调用关联 ID")
    event_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="关联运行事件 ID 或序号标识")
    tool_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="规范化工具名称")
    tool_version: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="工具绑定版本标识")
    args_digest: Mapped[str] = mapped_column(String(64), nullable=False, comment="规范化入参 SHA-256 摘要")
    auth_ref: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="授权决策或人工审批证据引用标识")
    effect: Mapped[str] = mapped_column(String(16), nullable=False, comment="工具副作用类型：read / write")
    recovery: Mapped[str] = mapped_column(String(16), nullable=False, comment="工具恢复策略：safe / idempotent / compensated / manual")
    state: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default="prepared",
        server_default="prepared",
        comment="操作状态机：prepared / waiting_approval / authorized / rejected / dispatching / succeeded / failed / unknown",
    )
    failure_disposition: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment="失败归因分类：not_sent（确认未发送）/ remote_persistent_failure（远端持久失败）/ uncertain（不确定）",
    )
    dispatch_epoch: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="取得本地派发权的执行世代号（与 AgentRun.lease_epoch 对齐）",
    )
    dispatch_worker_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="取得本地派发权的 Worker 实例 ID")
    dispatch_attempt_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="取得本地派发权的执行租约令牌")
    external_receipt: Mapped[dict | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="外部系统回执、幂等收据或迟到旧尝试提交的待核实证据",
    )
    result_ref: Mapped[dict | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="结果载荷或产物引用快照（供恢复重放按序补齐协议消息）",
    )
    dispatched_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="原子转入 dispatching 发起 I/O 前的时间")
    finished_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="进入终态或完成人工对账的时间")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发 CAS 乐观锁版本号")
