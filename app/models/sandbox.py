from datetime import datetime
from typing import Any

from sqlalchemy import Boolean, Index, Integer, JSON, String, UniqueConstraint, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.tool import SandboxLeaseState
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class SandboxLease(CustomBaseModel):
    __table_name__ = "sandbox_lease"
    __table_args__ = (
        Index("ix_yp_sandbox_lease_state_idle", "state", "idle_expires_at"),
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


class WorkspaceMergeIntent(CustomBaseModel):
    """隔离子工作区交付物合入父工作区的持久化待办意图与单向状态机账本表。"""

    __table_name__ = "workspace_merge_intent"
    __enable_auto_id__ = False
    __tenant_scope__ = "strict"
    __table_args__ = (
        UniqueConstraint("child_run_id", "checkpoint_id", name="uq_yp_workspace_merge_intent_child_ckpt"),
        Index(
            "ix_yp_workspace_merge_intent_active_scope",
            "target_scope_key",
            "state",
            "create_time",
            sqlite_where=text("state IN ('pending', 'merging', 'retryable') AND is_deleted = 0"),
            postgresql_where=text("state IN ('pending', 'merging', 'retryable') AND is_deleted = 0"),
        ),
        Index(
            "ix_yp_workspace_merge_intent_retry_due",
            "state",
            "next_retry_at",
            "create_time",
            sqlite_where=text("state IN ('pending', 'merging', 'retryable') AND is_deleted = 0"),
            postgresql_where=text("state IN ('pending', 'merging', 'retryable') AND is_deleted = 0"),
        ),
        {"comment": "隔离子工作区终态交付物合入父工作区意图与状态机账本表"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="待合并意图记录 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="运行所有者用户 ID")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联会话 ID")
    parent_run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="直接父运行 ID")
    child_run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="已完成隔离子运行 ID")
    checkpoint_id: Mapped[str] = mapped_column(
        String(128),
        nullable=False,
        comment="子运行终态检查点 ID（与 child_run_id 联合构成业务提交唯一身份）",
    )
    child_lease_epoch: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="子运行完成提交时的执行世代号",
    )
    target_scope_key: Mapped[str] = mapped_column(String(128), nullable=False, index=True, comment="目标父工作区存储作用域键")
    child_scope_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="子工作区存储作用域键")
    state: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default="pending",
        server_default="pending",
        comment="合并状态机：pending / merging / retryable / merged",
    )
    merge_attempt_token: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        comment="当前取得合并执行权的互斥尝试令牌（防止迟到失败回执覆盖终态）",
    )
    merging_started_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="当前进入 merging 执行的时间戳",
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="累计合并执行尝试次数")
    next_retry_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="下次允许后台补偿重试的时间")
    declared_output_paths: Mapped[dict[str, Any] | list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="子运行声明待合入父工作区的输出相对路径清单",
    )
    merged_paths: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="已成功干净合入父工作区的路径清单",
    )
    conflict_paths: Mapped[list[list[str]]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="发生三方冲突并另存副本的路径对清单",
    )
    skipped_paths: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="跳过未合入的路径清单",
    )
    artifact_ids: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default="[]",
        comment="本次合并对应的不可变交付物 ID 清单",
    )
    result_parent_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="合并生效后的父工作区提交版本号")
    result_parent_manifest_sha256: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        comment="合并生效后的父工作区内容清单 SHA-256 摘要",
    )
    committed: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
        comment="本次合并是否向父工作区产生了实际文件变更",
    )
    last_error: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="最近一次合并失败的脱敏错误摘要")
    merged_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="进入终态 merged 的完成时间")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发 CAS 乐观锁版本号")
