# -*- coding: utf-8 -*-
"""多人多智能体协作空间领域 ORM 模型（5 张业务表）。"""

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, Index, Integer, JSON, String, Text, UniqueConstraint, false, true
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceApprovalPolicy,
    SpaceAutomationManagePolicy,
    SpaceCredentialMode,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceVisibility,
)
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class CollabSpace(CustomBaseModel):
    __table_name__ = "collab_space"
    __table_args__ = (
        Index("ix_yp_collab_space_owner_archived", "owner_id", "is_deleted", "archived", "update_time"),
        {
            "comment": "多人多智能体协作空间表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="协作空间 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="协作空间创建者/群主用户 ID")
    title: Mapped[str] = mapped_column(String(128), nullable=False, comment="协作空间名称")
    context_prompt: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="群协作背景与目标，自动注入群内 Agent 上下文")
    default_model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="空间默认模型 ID；空值时回退 Agent 或平台默认模型")
    default_approval_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceApprovalPolicy.TRIGGER_USER.value,
        server_default=SpaceApprovalPolicy.TRIGGER_USER.value,
        comment="空间默认审批策略：trigger_user / space_admin / agent_owner",
    )
    automation_manage_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAutomationManagePolicy.ADMINS_ONLY.value,
        server_default=SpaceAutomationManagePolicy.ADMINS_ONLY.value,
        comment="空间自动任务管理权限策略：admins_only / all_members",
    )
    last_seq: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0", comment="空间内消息单调递增序号")
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否已归档")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class CollabSpaceMember(CustomBaseModel):
    __table_name__ = "collab_space_member"
    __table_args__ = (
        UniqueConstraint("space_id", "user_id", name="uq_yp_collab_space_member_pair"),
        Index("ix_yp_collab_space_member_user_active", "user_id", "removed_at", "space_id"),
        {
            "comment": "协作空间真人成员与角色表",
        },
    )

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
        UniqueConstraint("space_id", "agent_id", name="uq_yp_collab_space_agent_pair"),
        {
            "comment": "协作空间入驻智能体与单员权限配置表",
        },
    )

    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="入驻智能体 ID")
    added_by_user_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="拉入该智能体的成员用户 ID")
    credential_mode: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceCredentialMode.TRIGGER_USER.value,
        server_default=SpaceCredentialMode.TRIGGER_USER.value,
        comment="单员执行凭据模式：trigger_user / shared_delegated",
    )
    delegated_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="shared_delegated 模式下的凭据授权委托人用户 ID")
    access_tier: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceAgentAccessTier.READ_ONLY.value,
        server_default=SpaceAgentAccessTier.READ_ONLY.value,
        comment="单员工具读写档位：read_only / controlled_write",
    )
    approval_policy: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceApprovalPolicy.TRIGGER_USER.value,
        server_default=SpaceApprovalPolicy.TRIGGER_USER.value,
        comment="单员写操作审批策略：trigger_user / space_admin / agent_owner",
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
        UniqueConstraint("space_id", "seq", name="uq_yp_collab_message_space_seq"),
        Index("ix_yp_collab_message_space_vis_seq", "space_id", "visibility", "visible_to_user_id", "seq"),
        {
            "comment": "协作空间统一消息与事件时间线表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="空间消息 ID")
    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    seq: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="空间内单调递增消息序号")
    sender_type: Mapped[str] = mapped_column(String(16), nullable=False, comment="发送方类型：user / agent / system / automation")
    sender_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="发送方人类用户 ID")
    sender_agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="发送方智能体 ID")
    visibility: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceVisibility.SPACE_PUBLIC.value,
        server_default=SpaceVisibility.SPACE_PUBLIC.value,
        comment="消息可见性：space_public 全群可见，private_to_trigger 仅发起人可见",
    )
    visible_to_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="private_to_trigger 时唯一可见的目标用户 ID")
    content: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="消息正文内容")
    mentions: Mapped[list[dict]] = mapped_column(JSON, nullable=False, default=list, comment="结构化 @ 提及清单")
    artifact_ids: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="消息关联的文件产物 ID 列表")
    reply_to_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="引用的前置消息序号")
    thread_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联任务检查点线程 ID")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联智能体运行 ID")
    automation_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联群自动任务规则 ID")
    automation_dispatch_id: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="关联群自动任务派发记录 ID")
    payload: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="结构化扩展载荷（自动任务播报卡片或系统回执元信息）")
    withdrawn_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="撤回时间；空值表示未撤回")
    withdrawn_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="执行撤回操作的用户 ID")


class CollabFile(CustomBaseModel):
    __table_name__ = "collab_file"
    __table_args__ = (
        Index("ix_yp_collab_file_space_name_ver", "space_id", "filename", "visibility", "visible_to_user_id", "version_no"),
        {
            "comment": "协作空间群文件与版本演化记录表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="群文件记录 ID")
    space_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属协作空间 ID")
    artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="关联底层对象存储产物 ID")
    filename: Mapped[str] = mapped_column(String(255), nullable=False, comment="群文件展示名称")
    media_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="文件媒体类型")
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="文件字节大小")
    version_no: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="同名文件版本序号（1 起单调递增）")
    source_type: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceFileSource.USER_UPLOAD.value,
        server_default=SpaceFileSource.USER_UPLOAD.value,
        comment="文件来源：user_upload / agent_generated / automation_generated",
    )
    visibility: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=SpaceVisibility.SPACE_PUBLIC.value,
        server_default=SpaceVisibility.SPACE_PUBLIC.value,
        comment="文件可见性：space_public 全群可见，private_to_trigger 仅发起人可见",
    )
    visible_to_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="private_to_trigger 时唯一可见的目标用户 ID")
    producer_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="上传或触发产出的用户 ID")
    producer_agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="产出该文件的智能体 ID")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="产出该文件的运行 ID")
    message_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="关联群消息序号")
    change_summary: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="本版本变更摘要")
    removed_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="从群文件库移除时间；空值表示有效")
    removed_by_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="执行移除操作的用户 ID")
