# -*- coding: utf-8 -*-

from sqlalchemy import Boolean, Index, Integer, JSON, String, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel


class Skill(CustomBaseModel):
    __table_name__ = "skill"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_skill_tenant_owner_name",
            "tenant_id",
            "owner_id",
            "name",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_skill_platform_owner_name",
            "owner_id",
            "name",
            unique=True,
            sqlite_where=text("tenant_id IS NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NULL AND is_deleted = 0"),
        ),
        {
            "comment": "用户 Skill 表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享 Skill")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="创建用户 ID")
    name: Mapped[str] = mapped_column(String(64), nullable=False, comment="Skill 唯一名称")
    display_name: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="Skill 用户自定义显示名称（可含中英文）；空值时回退 name")
    description: Mapped[str] = mapped_column(String(1024), nullable=False, comment="Skill 简介")
    category: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="分组名称")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用")
    current_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="当前生效版本号")
    published_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="当前已发布核准的不可变 SkillVersion 版本号")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class SkillVersion(CustomBaseModel):
    __table_name__ = "skill_version"
    __tenant_scope__ = "dual"
    __table_args__ = (
        UniqueConstraint("skill_id", "version", name="uq_loom_skill_version_number"),
        {
            "comment": "Skill 不可变包版本表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享 Skill 版本")
    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="Skill ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, comment="不可变版本号")
    description: Mapped[str] = mapped_column(String(1024), nullable=False, default="", comment="该版本 SKILL.md 简介")
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="规范化文件包内容 SHA-256")
    package_artifact_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="规范化不可变 ZIP 资源 ID")
    manifest: Mapped[list] = mapped_column(JSON, nullable=False, comment="包内文件元数据清单")
    allowed_tools: Mapped[list] = mapped_column(JSON, nullable=False, default=list, comment="SKILL.md 声明的允许工具列表")
    has_scripts: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="包内 scripts/ 是否存在可执行脚本")
    frontmatter_meta: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="SKILL.md 扩展 frontmatter 元数据")
    file_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="包内文件总数")
    total_bytes: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="包内解压总字节数")


class AgentSkill(CustomBaseModel):
    __table_name__ = "agent_skill"
    __tenant_scope__ = "dual"
    __table_args__ = (
        UniqueConstraint("agent_id", "skill_id", name="uq_loom_agent_skill_pair"),
        {
            "comment": "智能体关联 Skill 版本表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享智能体 Skill 绑定")
    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="智能体 ID")
    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="Skill ID")
    skill_version: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        default=None,
        comment="显式锁定的 Skill 版本号；空值表示自动跟随当前主体可见的最高有效版本",
    )


class RunSkill(CustomBaseModel):
    __table_name__ = "run_skill"
    __table_args__ = (
        UniqueConstraint("run_id", "skill_id", name="uq_loom_run_skill_pair"),
        {
            "comment": "运行使用的 Skill 版本表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="运行 ID")
    skill_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="Skill ID")
    skill_version: Mapped[int] = mapped_column(Integer, nullable=False, comment="运行固定版本号")
    activated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="本轮是否已通过 load_skill 激活并允许沙箱只读水合")
