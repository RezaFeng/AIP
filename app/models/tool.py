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
    environment_image: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="环境绑定的基础镜像标识")
    environment_lock: Mapped[list | None] = mapped_column(JSON, nullable=True, comment="锁定解析后的依赖包清单")
    environment_error_code: Mapped[str | None] = mapped_column(String(48), nullable=True, comment="环境准备失败原因码")
    environment_error_detail: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="脱敏的环境准备错误摘要")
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


class SandboxLease(CustomBaseModel):
    __table_name__ = "sandbox_lease"
    __table_args__ = (
        Index("ix_yp_sandbox_lease_state_idle", "state", "idle_expires_at"),
        {"comment": "会话级有状态沙箱租约与休眠快照"},
    )

    scope_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, comment="会话级沙箱作用域唯一键")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="沙箱所有者用户 ID")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联会话 ID")
    provider: Mapped[str] = mapped_column(String(24), nullable=False, comment="沙箱隔离后端驱动类型")
    sandbox_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="远端或本地运行中沙箱实例 ID")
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
