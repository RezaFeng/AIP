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

    skill_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(64), nullable=False)
    display_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    description: Mapped[str] = mapped_column(String(1024), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    visibility: Mapped[str] = mapped_column(String(16), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    current_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)


class UserToolVersion(CustomBaseModel):
    __table_name__ = "user_tool_version"
    __table_args__ = (
        UniqueConstraint("tool_id", "version", name="uq_yp_user_tool_version_number"),
        {"comment": "用户脚本 Tool 不可变版本"},
    )

    tool_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    input_schema: Mapped[dict] = mapped_column(JSON, nullable=False)
    effect: Mapped[str] = mapped_column(String(16), nullable=False)
    recovery_policy: Mapped[str] = mapped_column(String(24), nullable=False, default=RecoveryPolicy.SAFE)
    requires_approval: Mapped[bool] = mapped_column(Boolean, nullable=False)
    verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    requirements: Mapped[list] = mapped_column(JSON, nullable=False, default=list)
    environment_state: Mapped[str] = mapped_column(String(24), nullable=False, default=ToolEnvironmentState.NOT_REQUIRED)
    environment_spec_hash: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    environment_key: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    environment_image: Mapped[str | None] = mapped_column(String(128), nullable=True)
    environment_lock: Mapped[list | None] = mapped_column(JSON, nullable=True)
    environment_manifest: Mapped[list | None] = mapped_column(JSON, nullable=True)
    environment_error_code: Mapped[str | None] = mapped_column(String(48), nullable=True)
    environment_error_detail: Mapped[str | None] = mapped_column(String(256), nullable=True)
    environment_lease_token: Mapped[str | None] = mapped_column(String(36), nullable=True)
    environment_lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True)
    environment_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    script_language: Mapped[str | None] = mapped_column(String(16), nullable=True)
    source_code: Mapped[str | None] = mapped_column(Text, nullable=True)


class AgentTool(CustomBaseModel):
    __table_name__ = "agent_tool"
    __table_args__ = (
        UniqueConstraint("agent_id", "tool_id", name="uq_yp_agent_tool_pair"),
        {"comment": "智能体关联的脚本 Tool 版本"},
    )

    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    tool_id: Mapped[int] = mapped_column(Integer, nullable=False)
    tool_version: Mapped[int] = mapped_column(Integer, nullable=False)


class RunTool(CustomBaseModel):
    __table_name__ = "run_tool"
    __table_args__ = (
        UniqueConstraint("run_id", "tool_id", name="uq_yp_run_tool_pair"),
        {"comment": "运行可调用的脚本 Tool 版本快照"},
    )

    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    tool_id: Mapped[int] = mapped_column(Integer, nullable=False)
    tool_version: Mapped[int] = mapped_column(Integer, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    requires_approval: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    approval_policy: Mapped[dict | None] = mapped_column(JSON, nullable=True)


class ToolInvocation(CustomBaseModel):
    __table_name__ = "tool_invocation"
    __table_args__ = (
        UniqueConstraint("run_id", "call_id", name="uq_yp_tool_invocation_call"),
        {"comment": "工具调用审计记录"},
    )

    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    call_id: Mapped[str] = mapped_column(String(36), nullable=False)
    tool_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    tool_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    mcp_connection_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    mcp_tool_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    arguments_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    failure_code: Mapped[str | None] = mapped_column(String(32), nullable=True)


class ToolExecutionGate(CustomBaseModel):
    __table_name__ = "tool_execution_gate"
    __table_args__ = ({"comment": "工具并发容量判定闸门"},)
    __enable_audit_columns__ = False

    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class ToolExecutionLease(CustomBaseModel):
    __table_name__ = "tool_execution_lease"
    __table_args__ = ({"comment": "工具调用与依赖准备资源租约"},)

    token: Mapped[str] = mapped_column(String(36), nullable=False, unique=True)
    kind: Mapped[str] = mapped_column(String(24), nullable=False, index=True)
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True)
    expires_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, index=True)


class SandboxLease(CustomBaseModel):
    __table_name__ = "sandbox_lease"
    __table_args__ = (
        Index("ix_yp_sandbox_lease_state_idle", "state", "idle_expires_at"),
        {"comment": "会话级有状态沙箱租约与休眠快照"},
    )

    scope_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True)
    workspace_thread_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True)
    provider: Mapped[str] = mapped_column(String(24), nullable=False)
    sandbox_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    jupyter_context_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    state: Mapped[str] = mapped_column(String(24), nullable=False, default=SandboxLeaseState.ACTIVE, index=True)
    snapshot_storage_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    snapshot_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    snapshot_bytes: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    synced_inputs: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True)
    last_active_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, default=lambda: shanghai_now(naive=True))
    idle_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, index=True)
