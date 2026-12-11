# -*- coding: utf-8 -*-

from datetime import datetime
from decimal import Decimal

from sqlalchemy import Boolean, Index, Integer, JSON, Numeric, String, Text, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.model import ModelThinkingMode
from app.core.enums.tool import BuiltinCapability
from app.core.settings import RunRuntimeSettings
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class AgentConfig(CustomBaseModel):
    __table_name__ = "agent_config"
    __table_args__ = (
        Index(
            "uq_yp_agent_config_system_default",
            "is_system_default",
            unique=True,
            sqlite_where=text("is_system_default = 1 AND is_deleted = 0"),
            postgresql_where=text("is_system_default IS TRUE AND is_deleted = 0"),
        ),
        {
            "comment": "用户智能体配置与草稿主表",
        },
    )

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
    prompt_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", comment="当前最新修订版本号")
    published_revision: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        server_default="1",
        comment="当前线上发布的不可变修订号",
    )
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
    max_model_calls: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="每轮模型调用次数上限")
    max_tool_calls: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="每轮工具调用次数上限")
    max_total_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="每轮上游报告的总 Token 上限")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用")
    is_system_default: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
        index=True,
        comment="是否为平台默认主控智能体（全局唯一、不可删除停用）",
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


class AgentRevision(CustomBaseModel):
    __table_name__ = "agent_revision"
    __table_args__ = (
        {
            "comment": "智能体全配置不可变修订版本快照表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    agent_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="智能体 ID")
    revision: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False, comment="单调递增不可变修订号")
    spec: Mapped[dict] = mapped_column(JSON, nullable=False, comment="冻结的完整不可变 AgentSpec 快照")
    spec_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="规范化 AgentSpec 的 SHA-256 指纹")
    prompt_content: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="该修订版本的系统指令原文")
    prompt_digest: Mapped[str] = mapped_column(String(64), nullable=False, comment="系统指令原文 SHA-256 指纹")
    change_note: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="本次发布或回滚说明")
    editor_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="发布人用户 ID，迁移基线为空")
    published_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, default=shanghai_now, comment="版本发布时间")


class PromptEvaluation(CustomBaseModel):
    __table_name__ = "prompt_evaluation"
    __table_args__ = (
        Index(
            "uq_yp_prompt_evaluation_agent_idempotency",
            "agent_id",
            "idempotency_key",
            unique=True,
            sqlite_where=text("idempotency_key IS NOT NULL"),
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        Index("ix_yp_prompt_eval_state_saved_id", "state", "saved_at", "id"),
        Index("ix_yp_prompt_eval_state_lease_expires", "state", "lease_expires_at"),
        {
            "comment": "智能体异步对比评测任务与报告表",
        },
    )

    __enable_auto_id__ = False
    __enable_audit_columns__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="评测任务与报告 ID")
    agent_id: Mapped[int] = mapped_column(Integer, index=True, comment="智能体 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", index=True, comment="发起评测的用户 ID")
    state: Mapped[str] = mapped_column(String(24), nullable=False, default="completed", server_default="completed", index=True, comment="评测任务状态")
    source_revision: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="基准对比修订号")
    target_revision: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="目标对比修订号")
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="评测提交幂等键")
    error_message: Mapped[str | None] = mapped_column(String(512), nullable=True, comment="任务失败时的脱敏错误说明")
    report: Mapped[dict] = mapped_column(JSON, comment="版本、模型参数、固定样本与逐项结果")
    revision: Mapped[int] = mapped_column(Integer, default=1, comment="人工复核乐观锁版本号")
    lease_owner: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="当前领取该评测任务的执行器标识")
    lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="执行器租约到期时间")
    started_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="任务开始执行时间")
    finished_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="任务结束时间")
    saved_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), default=shanghai_now, comment="报告创建或保存时间")
