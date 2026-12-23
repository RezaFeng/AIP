# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import BigInteger, Index, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime


class Artifact(CustomBaseModel):
    """保存文件授权信息，文件正文由私有存储管理。"""

    __table_name__ = "artifact"
    __table_args__ = (
        UniqueConstraint("run_id", "publication_key", name="uq_loom_artifact_run_publication_key"),
        Index("ix_loom_artifact_state_expires", "state", "expires_at"),
        Index("ix_loom_artifact_owner_quota", "owner_id", "state", "is_deleted", "expires_at", "byte_size"),
        Index("ix_loom_artifact_owner_sha256", "owner_id", "sha256"),
        Index("ix_loom_artifact_owner_filename", "owner_id", "filename"),
        {
            "comment": "用户附件与运行产物表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="文件 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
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
