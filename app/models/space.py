# -*- coding: utf-8 -*-
"""多人多智能体协作空间领域 ORM 模型（5 张业务表）。"""

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, Index, Integer, JSON, String, Text, UniqueConstraint, false, text, true
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceAmbientAccessTier,
    SpaceApprovalPolicy,
    SpaceAutoRespondMode,
    SpaceAutomationManagePolicy,
    SpaceFileSource,
    SpaceMemberRole,
)
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class CollabSpace(CustomBaseModel):
    __table_name__ = "collab_space"
    __table_args__ = (
        Index("ix_loom_collab_space_owner_archived", "owner_id", "is_deleted", "archived", "update_time"),
        {
            "comment": "多人多智能体协作空间表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="协作空间 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="协作空间创建者/群主用户 ID")
    title: Mapped[str] = mapped_column(String(128), nullable=False, comment="协作空间名称")
    context_prompt: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="群协作背景与目标，自动注入群内 Agent 上下文")
    default_model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="空间默认模型 ID；空值时回退 Agent 或平台默认模型")
    default_approval_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceApprovalPolicy.TRIGGER_USER.value,
        server_default=SpaceApprovalPolicy.TRIGGER_USER.value,
        comment="空间默认工具审批策略：trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
    )
    default_access_tier: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAgentAccessTier.CONTROLLED_WRITE.value,
        server_default=SpaceAgentAccessTier.CONTROLLED_WRITE.value,
        comment="空间默认工具权限档位：read_only / controlled_write / auto_approve",
    )
    ambient_access_tier: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAmbientAccessTier.INHERIT.value,
        server_default=SpaceAmbientAccessTier.INHERIT.value,
        comment="空间智能感知（AMBIENT）触发时的工具权限档位上限：inherit / controlled_write / read_only",
    )
    automation_manage_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAutomationManagePolicy.ALL_MEMBERS.value,
        server_default=SpaceAutomationManagePolicy.ALL_MEMBERS.value,
        comment="空间自动任务管理权限策略：admins_only / all_members",
    )
    auto_respond_mode: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAutoRespondMode.SMART_ASSIST.value,
        server_default=SpaceAutoRespondMode.SMART_ASSIST.value,
        comment="智能感知自动响应模式：smart_assist 智能感知介入，mention_only 仅显式 @ 触发",
    )
    router_prompt: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="",
        server_default="",
        comment="协作空间话题路由与智能感知自定义路由提示词",
    )
    router_model_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="协作空间路由与智能感知专用模型 ID；空值时回退 SUMMARY 或空间默认模型",
    )
    router_thinking_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=ModelThinkingMode.DISABLED.value,
        server_default=ModelThinkingMode.DISABLED.value,
        comment="协作空间路由与智能感知模型的思考模式与强度档位（默认 disabled）",
    )
    assistant_delegated_by_user_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="内置群助手外部工具与私有技能的凭据授权管理员用户 ID",
    )
    assistant_access_tier: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAgentAccessTier.INHERIT.value,
        server_default=SpaceAgentAccessTier.INHERIT.value,
        comment="内置群助手外部工具权限档位：inherit（跟随群默认）/ read_only / controlled_write / auto_approve",
    )
    assistant_approval_policy: Mapped[str | None] = mapped_column(
        String(24),
        nullable=True,
        comment="内置群助手写操作审批策略覆写；空值继承空间 default_approval_policy",
    )
    last_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0", comment="空间内消息单调递增序号")
    last_message_seq: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="空间最新有效消息序号（反范式冗余用于 O(1) 列表渲染）",
    )
    last_message_preview: Mapped[str | None] = mapped_column(
        String(160),
        nullable=True,
        comment="空间最新有效消息预览摘要（反范式冗余用于 O(1) 列表渲染）",
    )
    last_message_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="空间最新有效消息发送时间（反范式冗余用于 O(1) 列表渲染）",
    )
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否已归档")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class CollabSpaceMember(CustomBaseModel):
    __table_name__ = "collab_space_member"
    __table_args__ = (
        UniqueConstraint("space_id", "user_id", name="uq_loom_collab_space_member_pair"),
        Index("ix_loom_collab_space_member_user_active", "user_id", "removed_at", "space_id"),
        Index(
            "uq_loom_collab_space_single_active_owner",
            "space_id",
            unique=True,
            sqlite_where=text("role = 'owner' AND removed_at IS NULL AND is_deleted = 0"),
            postgresql_where=text("role = 'owner' AND removed_at IS NULL AND is_deleted = 0"),
        ),
        {
            "comment": "协作空间真人成员与角色表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="成员用户 ID")
    role: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=SpaceMemberRole.MEMBER.value,
        server_default=SpaceMemberRole.MEMBER.value,
        comment="空间角色：owner / admin / member",
    )
    invited_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="邀请人用户 ID")
    last_read_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0", comment="成员已读消息游标序号")
    last_mention_seq: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        default=0,
        server_default="0",
        comment="成员最近一次被 @ 提及的消息序号（用于 O(1) 未读提及红点判定）",
    )
    joined_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="加入协作空间时间",
    )
    removed_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="移出协作空间时间；空值表示仍在群内")


class CollabSpaceAgent(CustomBaseModel):
    __table_name__ = "collab_space_agent"
    __table_args__ = (
        UniqueConstraint("space_id", "agent_id", name="uq_loom_collab_space_agent_pair"),
        {
            "comment": "协作空间入驻智能体与单员权限配置表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="入驻智能体 ID")
    added_by_user_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="拉入该智能体的成员用户 ID")
    delegated_by_user_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="群共用智能体的凭据授权委托人用户 ID")
    access_tier: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAgentAccessTier.INHERIT.value,
        server_default=SpaceAgentAccessTier.INHERIT.value,
        comment="单员工具权限档位：inherit（跟随群默认）/ read_only / controlled_write / auto_approve",
    )
    approval_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceApprovalPolicy.INHERIT.value,
        server_default=SpaceApprovalPolicy.INHERIT.value,
        comment="单员工具审批策略：inherit（跟随群默认）/ trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
    )
    workspace_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=AgentWorkspaceMode.ISOLATED.value,
        server_default=AgentWorkspaceMode.ISOLATED.value,
        comment="群内任务沙箱工作区模式：isolated / readonly",
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=true(), comment="是否在群内启用")
    removed_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="移出协作空间时间；空值表示仍在群内")


class CollabMessage(CustomBaseModel):
    __table_name__ = "collab_message"
    __table_args__ = (
        UniqueConstraint("space_id", "seq", name="uq_loom_collab_message_space_seq"),
        Index("ix_loom_collab_message_space_seq", "space_id", "is_deleted", "seq"),
        Index(
            "uq_loom_collab_message_idem",
            "space_id",
            "sender_user_id",
            "idempotency_key",
            unique=True,
            sqlite_where=text("idempotency_key IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("idempotency_key IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "ix_loom_collab_message_routing_due",
            "routing_due_at",
            "seq",
            sqlite_where=text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
            postgresql_where=text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
        ),
        {
            "comment": "协作空间统一消息与事件时间线表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="空间消息 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="空间内单调递增消息序号")
    sender_type: Mapped[str] = mapped_column(String(16), nullable=False, comment="发送方类型：user / agent / system / automation")
    sender_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="发送方人类用户 ID")
    sender_agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="发送方智能体 ID；空值表示内置群助手")
    content: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="消息正文内容")
    annotations: Mapped[list[dict]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default=text("'[]'"),
        comment="群消息附带的交付物结构化批注列表（含定位与原文摘录快照）",
    )
    mentions: Mapped[list[dict]] = mapped_column(JSON, nullable=False, default=list, comment="结构化 @ 提及清单")
    artifact_ids: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="消息关联的文件产物 ID 列表")
    reply_to_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="引用的前置消息序号")
    session_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联空间话题会话 ID")
    thread_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联任务检查点线程 ID")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联智能体运行 ID")
    automation_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联群自动任务规则 ID")
    automation_dispatch_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="关联群自动任务派发记录 ID")
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="客户端发送消息幂等键")
    payload: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="结构化扩展载荷（自动任务播报卡片或系统回执元信息）")
    withdrawn_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="撤回时间；空值表示未撤回")
    withdrawn_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="执行撤回操作的用户 ID")
    routing_state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="none",
        server_default="none",
        comment="异步路由状态：none 无需路由 / pending 待认领 / claimed 已认领 / done 已完成 / skipped 已跳过",
    )
    routing_mode: Mapped[str | None] = mapped_column(
        String(16),
        nullable=True,
        comment="异步路由模式：explicit 显式点名话题路由 / ambient 智能感知环境路由",
    )
    routing_payload: Mapped[dict | None] = mapped_column(
        JSON,
        nullable=True,
        comment="异步路由持久化上下文载荷（显式待路由目标规格、技能、思考模式等）",
    )
    routing_due_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="异步路由最早可认领执行时间（含智能感知防抖延迟或瞬时重试退避）",
    )
    routing_lease_token: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        comment="当前认领该路由任务的 Worker 租约令牌",
    )
    routing_lease_expires_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="当前路由认领租约过期时间",
    )
    routing_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="异步路由累计认领尝试次数（超限自动跳过）",
    )


class CollabFile(CustomBaseModel):
    __table_name__ = "collab_file"
    __table_args__ = (
        UniqueConstraint("space_id", "artifact_id", name="uq_loom_collab_file_space_artifact"),
        Index("ix_loom_collab_file_space_name_ver", "space_id", "filename", "version_no"),
        Index("ix_loom_collab_file_space_latest", "space_id", "is_latest", "removed_at", "is_deleted"),
        {
            "comment": "协作空间群文件与版本演化记录表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="群文件记录 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="关联底层对象存储产物 ID")
    filename: Mapped[str] = mapped_column(String(255), nullable=False, comment="群文件展示名称")
    media_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="文件媒体类型")
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="文件字节大小")
    version_no: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="同名文件版本序号（1 起单调递增）")
    is_latest: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, server_default=true(), comment="是否为同名文件的当前最新版本")
    source_type: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceFileSource.USER_UPLOAD.value,
        server_default=SpaceFileSource.USER_UPLOAD.value,
        comment="文件来源：user_upload / agent_generated / automation_generated",
    )
    producer_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="上传或触发产出的用户 ID")
    producer_agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="产出该文件的智能体 ID；空值表示内置群助手")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="产出该文件的运行 ID")
    message_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="关联群消息序号")
    change_summary: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="本版本变更摘要")
    removed_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="从群文件库移除时间；空值表示有效")
    removed_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="执行移除操作的用户 ID")
