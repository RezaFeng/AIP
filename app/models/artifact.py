# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import BigInteger, Index, Integer, JSON, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime


class Artifact(CustomBaseModel):
    """保存文件授权信息，文件正文由私有存储管理。"""

    __table_name__ = "artifact"
    __table_args__ = (
        UniqueConstraint("run_id", "publication_key", name="uq_yp_artifact_run_publication_key"),
        Index("ix_yp_artifact_state_expires", "state", "expires_at"),
        Index("ix_yp_artifact_owner_quota", "owner_id", "state", "is_deleted", "expires_at", "byte_size"),
        Index("ix_yp_artifact_owner_sha256", "owner_id", "sha256"),
        Index("ix_yp_artifact_owner_filename", "owner_id", "filename"),
        {
            "comment": "用户附件与运行产物表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="文件 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="文件所属用户 ID")
    run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="关联运行 ID")
    publication_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="同一运行内的产物发布幂等键")
    filename: Mapped[str] = mapped_column(String(255), nullable=False, comment="展示用原始文件名")
    media_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="校验后的文件类型")
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="文件字节数")
    sha256: Mapped[str] = mapped_column(String(64), nullable=False, comment="文件 SHA-256 摘要")
    storage_key: Mapped[str] = mapped_column(String(80), nullable=False, unique=True, comment="随机私有存储键")
    source: Mapped[str] = mapped_column(String(16), nullable=False, comment="文件来源：upload、skill_resource 或 generated")
    visibility: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="deliverable",
        server_default="deliverable",
        comment="生成产物可见范围：deliverable（用户交付物）或 internal（内部交接）",
    )
    source_path: Mapped[str | None] = mapped_column(
        String(255),
        nullable=True,
        comment="工作区发布时的相对源路径，用于同轮编辑自动刷新暂存快照",
    )
    state: Mapped[str] = mapped_column(String(16), nullable=False, comment="文件状态：pending、ready 或 deleted")
    expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="文件到期时间")

    tool_result: Mapped[dict | None] = mapped_column(JSON(none_as_null=True), nullable=True, comment="工具单次响应的脱敏结果范围与调用来源")


class ArtifactSource(CustomBaseModel):
    __table_name__ = "artifact_source"
    __table_args__ = (
        UniqueConstraint("target_artifact_id", "source_artifact_id", name="uq_yp_artifact_source_pair"),
        UniqueConstraint("target_artifact_id", "position", name="uq_yp_artifact_source_position"),
        {
            "comment": "模型生成文件与此前读取的旧产物关系",
        },
    )

    target_artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="新产物 ID")
    source_artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="旧产物 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="生成运行 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="产物所有者 ID")
    position: Mapped[int] = mapped_column(Integer, nullable=False, comment="首次读取顺序")


class ArtifactOwnerLock(CustomBaseModel):
    """独立的用户文件配额行锁协调表，避免争抢 Admin 主表行锁。"""

    __table_name__ = "artifact_owner_lock"
    __table_args__ = (
        {
            "comment": "文件配额并发协调锁表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    owner_id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="文件所属用户 ID")
