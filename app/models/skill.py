# -*- coding: utf-8 -*-

from sqlalchemy import Boolean, Integer, JSON, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel

class Skill(CustomBaseModel):
    __table_name__ = "skill"
    __table_args__ = (
        UniqueConstraint("owner_id", "name", name="uq_yp_skill_owner_name"),
        {
            "comment": "用户 Skill 表",
        },
    )

    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="创建用户 ID")
    name: Mapped[str] = mapped_column(String(64), nullable=False, comment="Skill 唯一名称")
    description: Mapped[str] = mapped_column(String(1024), nullable=False, comment="Skill 简介")
    category: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="分组名称")
    visibility: Mapped[str] = mapped_column(String(16), nullable=False, comment="私有或公开")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用")
    current_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="当前版本号")


class SkillVersion(CustomBaseModel):
    __table_name__ = "skill_version"
    __table_args__ = (
        UniqueConstraint("skill_id", "version", name="uq_yp_skill_version_number"),
        {
            "comment": "Skill 不可变版本表",
        },
    )

    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="Skill ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, comment="版本号")
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="包内容 SHA256")
    files: Mapped[dict] = mapped_column(JSON, nullable=False, comment="UTF-8 文件路径与内容映射")
    manifest: Mapped[list] = mapped_column(JSON, nullable=False, comment="文件清单")


class AgentSkill(CustomBaseModel):
    __table_name__ = "agent_skill"
    __table_args__ = (
        UniqueConstraint("agent_id", "skill_id", name="uq_yp_agent_skill_pair"),
        {
            "comment": "智能体关联 Skill 版本表",
        },
    )

    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="智能体 ID")
    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="Skill ID")
    skill_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="固定 Skill 版本号")


class RunSkill(CustomBaseModel):
    __table_name__ = "run_skill"
    __table_args__ = (
        UniqueConstraint("run_id", "skill_id", name="uq_yp_run_skill_pair"),
        {
            "comment": "运行使用的 Skill 版本表",
        },
    )

    required_report: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default="0", comment="是否要求按本 Skill 模板交付报告")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="运行 ID")
    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="Skill ID")
    skill_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="运行固定版本号")


class SkillTemplate(CustomBaseModel):
    __table_name__ = "skill_template"
    __table_args__ = (
        UniqueConstraint("skill_id", "skill_version", "template_key", name="uq_yp_skill_template_resource"),
        {
            "comment": "Skill 版本固定的 DOCX 报告模板表",
        },
    )

    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属 Skill ID")
    skill_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="所属不可变 Skill 版本")
    template_key: Mapped[str] = mapped_column(String(255), nullable=False, comment="版本内唯一的规范化模板文件名")
    artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="私有模板文件 ID")
    fields_schema: Mapped[dict] = mapped_column(JSON, nullable=False, comment="报告数据 JSON Schema 契约")


class SkillDraft(CustomBaseModel):
    """每个 Skill 保留一个由修订号保护的可变工作区。"""

    __table_name__ = "skill_draft"
    __table_args__ = (
        UniqueConstraint("skill_id", name="uq_yp_skill_draft_skill"),
        {
            "comment": "Skill 文件包编辑草稿表",
        },
    )

    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="所属 Skill ID")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="草稿并发修订号")
    base_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="编辑基于的当前发布版本")
    files: Mapped[dict] = mapped_column(JSON, nullable=False, comment="逻辑路径到不可变文件资源的映射")
    settings: Mapped[dict] = mapped_column(JSON, nullable=False, comment="待发布的分组可见性和启用设置")


class SkillVersionFile(CustomBaseModel):
    """一个发布版本内的逻辑文件对应一个不可变私有文件。"""

    __table_name__ = "skill_version_file"
    __table_args__ = (
        UniqueConstraint("skill_id", "skill_version", "path", name="uq_yp_skill_version_file_path"),
        {
            "comment": "Skill 发布版本文件关联表",
        },
    )

    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属 Skill ID")
    skill_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="所属发布版本")
    path: Mapped[str] = mapped_column(String(255), nullable=False, comment="包内规范化相对文件路径")
    artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="不可变私有文件资源 ID")
    sha256: Mapped[str] = mapped_column(String(64), nullable=False, comment="发布时固定的文件摘要")


class SkillScript(CustomBaseModel):
    """按整个包摘要固定脚本试运行、依赖环境及 Tool 审计入口。"""

    __table_name__ = "skill_script"
    __table_args__ = (
        UniqueConstraint("skill_id", "package_hash", "path", name="uq_yp_skill_script_package_path"),
        {
            "comment": "Skill 文件包脚本执行绑定表",
        },
    )

    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属 Skill ID")
    package_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="试运行时固定的完整包摘要")
    path: Mapped[str] = mapped_column(String(255), nullable=False, comment="包内脚本路径")
    tool_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="托管的内部 Tool ID")
    tool_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="固定的内部 Tool 版本")
