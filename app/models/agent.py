# -*- coding: utf-8 -*-

from decimal import Decimal

from sqlalchemy import Boolean, Index, Integer, JSON, Numeric, String, Text, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.model import ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.core.settings import RunRuntimeSettings
from app.models.base import CustomBaseModel


class AgentConfig(CustomBaseModel):
    __table_name__ = "agent_config"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_agent_config_system_default",
            "tenant_id",
            "owner_id",
            "is_system_default",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_system_default = 1 AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_system_default IS TRUE AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_agent_config_space_assistant",
            "space_id",
            unique=True,
            sqlite_where=text("space_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("space_id IS NOT NULL AND is_deleted = 0"),
        ),
        {
            "comment": "用户智能体配置与草稿主表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享智能体")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="智能体所属用户 ID")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="智能体名称")
    description: Mapped[str | None] = mapped_column(String(1024), nullable=True, comment="智能体描述")
    icon: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="智能体图标标识")
    category: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True, comment="智能体分类标签")
    tags: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default=text("'[]'"),
        comment="智能体检索标签列表",
    )
    system_prompt: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="系统指令")
    welcome_message: Mapped[str | None] = mapped_column(String(2048), nullable=True, comment="欢迎语")
    default_model_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="默认模型 ID；系统默认主控留空时自动跟随平台默认可用模型",
    )
    summary_model_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="上下文摘要专用快模型 ID；留空回退平台摘要默认或主模型",
    )
    fallback_model_ids: Mapped[list[int]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default=text("'[]'"),
        comment="主模型不可用时的有序备选模型 ID 列表",
    )
    temperature: Mapped[Decimal] = mapped_column(Numeric(3, 2), nullable=False, default=Decimal("1"), comment="生成温度")
    max_output_tokens: Mapped[int | None] = mapped_column(
        Integer().evaluates_none(),
        nullable=True,
        default=RunRuntimeSettings().agent_default_max_output_tokens,
        comment="单次最大输出 Token 数，空值跟随供应商",
    )
    thinking_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=ModelThinkingMode.AUTO,
        server_default=ModelThinkingMode.AUTO,
        comment="模型思考模式：auto 跟随上游，enabled 启用，disabled 关闭",
    )
    model_timeout_seconds: Mapped[int | None] = mapped_column(
        Integer().evaluates_none(),
        nullable=True,
        default=RunRuntimeSettings().agent_default_model_timeout_seconds,
        comment="单次模型生成超时秒数，空值不设置平台倒计时",
    )
    tool_timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=RunRuntimeSettings().agent_default_tool_timeout_seconds,
        comment="单次工具执行超时秒数",
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用")
    is_system_default: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
        index=True,
        comment="是否为平台默认主控智能体（全局唯一、不可删除停用）",
    )
    space_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
        comment="归属协作空间 ID；非空表示该空间专属内置群助手配置实体，不在个人智能体列表暴露",
    )
    builtin_capabilities: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=lambda: [BuiltinCapability.CODE_EXECUTION.value, BuiltinCapability.SUBAGENT_DELEGATION.value],
        comment="Agent 启用的平台内置能力列表",
    )
    delegation_card: Mapped[dict] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        server_default=text("'{}'"),
        comment="多智能体协作委派契约（A2A DelegationCard）",
    )
    prompt_variables: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default=text("'[]'"),
        comment="允许在系统指令中渲染的安全运行时模板变量名",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="并发乐观锁配置版本号")
    published_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="当前已发布对外生效的配置版本号")
    published_snapshot: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="已发布对外生效的配置快照")
