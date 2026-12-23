from datetime import datetime

from sqlalchemy import Index, Integer, JSON, String
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.tool import SandboxLeaseState
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class SandboxLease(CustomBaseModel):
    __table_name__ = "sandbox_lease"
    __table_args__ = (
        Index("ix_loom_sandbox_lease_state_idle", "state", "idle_expires_at"),
        {"comment": "会话级有状态沙箱租约与休眠快照"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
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
    provisioned_contract_json: Mapped[dict | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="实例创建激活时固化的执行契约快照（CPU/内存/网络限制/只读隔离/运行主体）",
    )
    last_active_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="沙箱最近活跃时间戳",
    )
    idle_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, index=True, comment="空闲休眠到期时间")
    provisioning_token: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        comment="Write-Ahead 沙箱创建预写账本幂等握手令牌",
    )
    provisioning_started_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="沙箱进入 provisioning 预创建状态的时间戳",
    )
    workspace_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="工作区已提交单调版本号（用于跨进程提交检查与跨节点恢复校验）",
    )
    workspace_node_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="本地持久化工作区卷所在宿主节点亲和标识",
    )
    workspace_manifest_sha256: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        comment="工作区最近一次已提交内容清单 SHA-256 摘要",
    )
    provisioning_generation: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="沙箱创建单调代次号（每次预创建原子递增，激活后持久保留以区分同租约行不同代次实例）",
    )
    resource_marker: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        comment="绑定远端计算实例与当前代次的不可逆 SHA-256 归属摘要标记",
    )
    reclaim_token: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        comment="对账 GC 条件回收权互斥令牌",
    )
    reclaim_started_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="对账 GC 取得条件回收权的时间戳",
    )
