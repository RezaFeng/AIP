# -*- coding: utf-8 -*-

from datetime import datetime
from decimal import Decimal

from sqlalchemy import Boolean, Integer, JSON, Numeric, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.core.config import get_config
from app.core.enums.knowledge import KnowledgeAnswerMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now

class AgentConfig(CustomBaseModel):
    __table_name__ = "agent_config"
    __table_args__ = (
        {
            "comment": "用户智能体配置表",
        },
    )

    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="智能体所属用户 ID")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="智能体名称")
    description: Mapped[str | None] = mapped_column(String(1024), nullable=True, comment="智能体描述")
    workspace_aliases: Mapped[list[str] | None] = mapped_column(JSON(none_as_null=True), comment="用于工作区匹配的智能体别名")
    icon: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="智能体图标标识")
    system_prompt: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="系统指令")
    prompt_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", comment="当前系统指令版本")
    welcome_message: Mapped[str | None] = mapped_column(String(2048), nullable=True, comment="欢迎语")
    default_model_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="默认模型 ID")
    temperature: Mapped[Decimal] = mapped_column(Numeric(3, 2), nullable=False, default=Decimal("1"), comment="生成温度")
    max_output_tokens: Mapped[int | None] = mapped_column(
        Integer().evaluates_none(),
        nullable=True,
        default=lambda: get_config().AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
        comment="单次最大输出 Token 数，空值跟随供应商",
    )
    knowledge_mode: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=KnowledgeAnswerMode.AUTO,
        server_default=KnowledgeAnswerMode.AUTO,
        comment="知识回答模式：auto 智能融合，knowledge_only 仅知识库",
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
        default=lambda: get_config().AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS,
        comment="单次模型生成超时秒数，空值不设置平台倒计时",
    )
    tool_timeout_seconds: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=lambda: get_config().AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS,
        comment="单次工具执行超时秒数",
    )
    max_model_calls: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="每轮模型调用次数上限")
    max_tool_calls: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="每轮工具调用次数上限")
    max_total_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="每轮上游报告的总 Token 上限")
    max_estimated_cost: Mapped[Decimal | None] = mapped_column(Numeric(18, 6), nullable=True, comment="每轮估算成本上限")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用")
    builtin_capabilities: Mapped[list[str]] = mapped_column(
        JSON,
        nullable=False,
        default=lambda: [BuiltinCapability.CODE_EXECUTION.value],
        comment="Agent 启用的平台内置能力列表",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="配置版本号")


class AgentShare(CustomBaseModel):
    __table_name__ = "agent_share"
    __table_args__ = (
        UniqueConstraint("agent_id", "user_id", name="uq_yp_agent_share_agent_user"),
        {
            "comment": "智能体指定用户授权表",
        },
    )

    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="被共享智能体 ID")
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="获授权用户 ID")


class PromptVersion(CustomBaseModel):
    __table_name__ = "prompt_version"
    __table_args__ = (
        {
            "comment": "智能体系统指令不可变版本",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    agent_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="智能体 ID")
    version: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="系统指令版本")
    content: Mapped[str] = mapped_column(Text, comment="保存时的指令全文")
    digest: Mapped[str] = mapped_column(String(64), comment="指令全文 SHA-256")
    editor_id: Mapped[int | None] = mapped_column(Integer, comment="修改人，迁移基线为空")
    saved_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), default=shanghai_now, comment="版本记录时间")


class PromptEvaluation(CustomBaseModel):
    __table_name__ = "prompt_evaluation"
    __table_args__ = (
        {
            "comment": "智能体私有提示词对比报告",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="评测报告 ID")
    agent_id: Mapped[int] = mapped_column(Integer, index=True, comment="智能体 ID")
    report: Mapped[dict] = mapped_column(JSON, comment="版本、模型参数、固定样本与逐项结果")
    revision: Mapped[int] = mapped_column(Integer, default=1, comment="人工复核版本")
    saved_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), default=shanghai_now, comment="报告保存时间")
