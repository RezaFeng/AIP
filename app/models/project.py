# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import Boolean, Index, Integer, String, Text, UniqueConstraint, false
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class Project(CustomBaseModel):
    __table_name__ = "project"
    __table_args__ = (
        Index("ix_yp_project_owner_sidebar", "owner_id", "is_deleted", "archived", "pinned", "last_activity_at", "id"),
        {
            "comment": "单人项目工作区主表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="项目工作区 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="工作区所属用户 ID")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="工作区名称")
    description: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="工作区简要描述")
    icon: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="工作区图标标识")
    instructions: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default="",
        server_default="",
        comment="项目工作区规范指令（Markdown）",
    )
    default_agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="工作区可选默认首选智能体 ID")
    default_model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="工作区可选默认首选模型 ID")
    pinned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否在侧栏置顶")
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否已归档")
    last_activity_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="工作区最近活跃时间",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class ProjectFile(CustomBaseModel):
    __table_name__ = "project_file"
    __table_args__ = (
        UniqueConstraint("project_id", "artifact_id", name="uq_yp_project_file_project_artifact"),
        Index("ix_yp_project_file_project_active", "project_id", "is_deleted", "position", "id"),
        {
            "comment": "项目工作区共享参考文件关联表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    project_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属项目工作区 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="文件所属用户 ID")
    artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="关联正式产物或上传附件 ID")
    note: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="文件用途简注")
    position: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="工作区内展示与挂载排序序号")
