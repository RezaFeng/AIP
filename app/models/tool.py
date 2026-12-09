from datetime import datetime

from sqlalchemy import Boolean, Index, Integer, JSON, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.tool import RecoveryPolicy, SandboxLeaseState, ToolEnvironmentState
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class UserTool(CustomBaseModel):
    __table_name__ = "user_tool"
    __table_args__ = (
        UniqueConstraint("owner_id", "name", name="uq_yp_user_tool_owner_name"),
        UniqueConstraint("owner_id", "display_name", name="uq_yp_user_tool_owner_display_name"),
        {"comment": "用户创建的脚本 Tool"},
    )

    skill_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属 Skill ID（独立工具为空）")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="工具所有者用户 ID")
    name: Mapped[str] = mapped_column(String(64), nullable=False, comment="工具内部稳定名称")
    display_name: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="工具展示名称")
    description: Mapped[str] = mapped_column(String(1024), nullable=False, comment="工具功能说明")
    kind: Mapped[str] = mapped_column(String(16), nullable=False, comment="工具类别")
    visibility: Mapped[str] = mapped_column(String(16), nullable=False, comment="工具可见性范围")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用该工具")
    current_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="当前最新版本号")


class UserToolVersion(CustomBaseModel):
    __table_name__ = "user_tool_version"
    __table_args__ = (
        UniqueConstraint("tool_id", "version", name="uq_yp_user_tool_version_number"),
        {"comment": "用户脚本 Tool 不可变版本"},
    )

    tool_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属工具 ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, comment="不可变版本序号")
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="代码与定义内容 SHA-256 摘要")
    input_schema: Mapped[dict] = mapped_column(JSON, nullable=False, comment="固定版本的入参 JSON Schema")
    effect: Mapped[str] = mapped_column(String(16), nullable=False, comment="工具读写副作用分类")
    recovery_policy: Mapped[str] = mapped_column(String(24), nullable=False, default=RecoveryPolicy.SAFE, comment="失败或中断时的恢复策略")
    requires_approval: Mapped[bool] = mapped_column(Boolean, nullable=False, comment="调用前是否需要人工审批")
    verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="该版本是否已通过试运行验证")
    requirements: Mapped[list] = mapped_column(JSON, nullable=False, default=list, comment="声明的第三方依赖列表")
    environment_state: Mapped[str] = mapped_column(String(24), nullable=False, default=ToolEnvironmentState.NOT_REQUIRED, comment="依赖环境准备状态")
    environment_spec_hash: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True, comment="依赖规格内容摘要")
    environment_key: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True, comment="缓存环境目录键")
    environment_image: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="环境绑定的基础镜像标识")
    environment_lock: Mapped[list | None] = mapped_column(JSON, nullable=True, comment="锁定解析后的依赖包清单")
    environment_manifest: Mapped[list | None] = mapped_column(JSON, nullable=True, comment="环境产物校验清单")
    environment_error_code: Mapped[str | None] = mapped_column(String(48), nullable=True, comment="环境准备失败原因码")
    environment_error_detail: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="脱敏的环境准备错误摘要")
    environment_lease_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="依赖构建任务互斥租约令牌")
    environment_lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="依赖构建租约过期时间")
    environment_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="依赖环境累计准备尝试次数")
    script_language: Mapped[str | None] = mapped_column(String(16), nullable=True, comment="脚本语言类型")
    source_code: Mapped[str | None] = mapped_column(Text, nullable=True, comment="固定版本的脚本源码")


class AgentTool(CustomBaseModel):
    __table_name__ = "agent_tool"
    __table_args__ = (
        UniqueConstraint("agent_id", "tool_id", name="uq_yp_agent_tool_pair"),
        {"comment": "智能体关联的脚本 Tool 版本"},
    )

    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="智能体 ID")
    tool_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="关联的脚本工具 ID")
    tool_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="固定绑定的工具版本号")


class RunTool(CustomBaseModel):
    __table_name__ = "run_tool"
    __table_args__ = (
        UniqueConstraint("run_id", "tool_id", name="uq_yp_run_tool_pair"),
        {"comment": "运行可调用的脚本 Tool 版本快照"},
    )

    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    tool_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="脚本工具 ID")
    tool_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="本轮固定的工具版本号")
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="本轮固定的版本内容摘要")
    requires_approval: Mapped[bool | None] = mapped_column(Boolean, nullable=True, comment="本轮是否需要人工审批")
    approval_policy: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="本轮有效的审批策略快照")


class ToolInvocation(CustomBaseModel):
    __table_name__ = "tool_invocation"
    __table_args__ = (
        UniqueConstraint("run_id", "call_id", name="uq_yp_tool_invocation_call"),
        {"comment": "工具调用审计记录"},
    )

    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    call_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="单次工具调用唯一标识")
    tool_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="脚本工具 ID（非脚本工具为空）")
    tool_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="脚本工具版本号")
    mcp_connection_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="MCP 连接 ID（非 MCP 工具为空）")
    mcp_tool_name: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="MCP 远端工具名称")
    state: Mapped[str] = mapped_column(String(24), nullable=False, comment="调用执行审计状态")
    arguments_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="脱敏调用参数紧凑 JSON 摘要")
    failure_code: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="受控脱敏失败原因码")


class ToolExecutionGate(CustomBaseModel):
    __table_name__ = "tool_execution_gate"
    __table_args__ = ({"comment": "工具并发容量判定闸门"},)
    __enable_audit_columns__ = False

    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="容量闸门串行化修订号")


class ToolExecutionLease(CustomBaseModel):
    __table_name__ = "tool_execution_lease"
    __table_args__ = ({"comment": "工具调用与依赖准备资源租约"},)

    token: Mapped[str] = mapped_column(String(36), nullable=False, unique=True, comment="资源并发租约唯一令牌")
    kind: Mapped[str] = mapped_column(String(24), nullable=False, index=True, comment="租约资源类型")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="占用租约的用户 ID")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联运行 ID")
    expires_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, index=True, comment="租约自动过期时间")


class SandboxLease(CustomBaseModel):
    __table_name__ = "sandbox_lease"
    __table_args__ = (
        Index("ix_yp_sandbox_lease_state_idle", "state", "idle_expires_at"),
        {"comment": "会话级有状态沙箱租约与休眠快照"},
    )

    scope_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, comment="会话或工作区级沙箱作用域唯一键")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="沙箱所有者用户 ID")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联单人会话 ID")
    workspace_thread_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联多方工作区线程 ID")
    provider: Mapped[str] = mapped_column(String(24), nullable=False, comment="沙箱隔离后端驱动类型")
    sandbox_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="远端或本地运行中沙箱实例 ID")
    jupyter_context_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="常驻 Python Jupyter 内核上下文 ID")
    state: Mapped[str] = mapped_column(String(24), nullable=False, default=SandboxLeaseState.ACTIVE, index=True, comment="沙箱租约生命周期状态")
    snapshot_storage_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="休眠工作区快照私有存储键")
    snapshot_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="休眠快照文件 SHA-256 摘要")
    snapshot_bytes: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="休眠快照字节大小")
    synced_inputs: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="已声明式同步至只读 /input 的文件清单")
    last_active_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="沙箱最近活跃时间戳",
    )
    idle_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, index=True, comment="空闲休眠到期时间")
