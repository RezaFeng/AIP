# -*- coding: utf-8 -*-
"""文本运行执行上下文、中间件配置对象与轮后交付处理器。"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Protocol

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.tools import BaseTool
from langgraph.types import Command
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums import ArtifactOrigin, ArtifactState, MessageRole, RunState
from app.models.agent_run import AgentRun
from app.models.artifact import Artifact
from app.models.model_catalog import ModelCatalog
from app.models.run_approval import RunApproval
from app.services.knowledge_policy import verified_knowledge_answer
from app.services.runtime_adapter import RuntimeRunConfig
from app.services.skill_reports import required_report_delivered, required_report_skill_ids
from app.services.tool_registry import ToolContext, ToolSpec

ModelResolver = Callable[[AsyncSession, AgentRun], Awaitable[BaseChatModel]]
ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[tuple[list[BaseTool], dict[str, bool]]]]


@dataclass(slots=True)
class AuthorizedToolsConfig:
    """约束单次运行工具授权、用量会计和延迟加载的参数对象。"""

    allowed_names: set[str] | frozenset[str]
    sessions: async_sessionmaker[AsyncSession]
    run_id: str
    lease_token: str
    tool_timeout_seconds: int
    max_total_tokens: int | None = None
    max_estimated_cost: Decimal | None = None
    cost_input_price: Decimal | None = None
    cost_output_price: Decimal | None = None
    skill_paths: frozenset[str] = frozenset()
    tool_aliases: dict[str, str] | None = None
    model_timeout_seconds: int | None = None
    model_usage: list[AIMessage] | None = None
    deferred_tools: dict[str, BaseTool] | None = None
    session_allowed_names: set[str] | None = None
    approved_call_ids: set[str] | None = None
    provider_id: int | None = None
    memory_context: ToolContext | None = None
    tool_specs: dict[str, ToolSpec] = field(default_factory=dict)
    skill_allowed_tools: dict[str, frozenset[str]] = field(default_factory=dict)
    owner_id: int | None = None


@dataclass(slots=True)
class RunExecutionContext:
    """贯穿运行准备、检查点对账、执行循环和终态交付的上下文。"""

    sessions: async_sessionmaker[AsyncSession]
    run_id: str
    run: AgentRun
    lease_token: str
    thread_id: str
    model: BaseChatModel
    catalog_model: ModelCatalog | None
    tools: list[BaseTool]
    tool_specs: dict[str, ToolSpec]
    interrupt_on: dict[str, bool]
    deferred_tools: dict[str, BaseTool]
    aliases: dict[str, str]
    skill_files: dict[str, str]
    approval: RunApproval | None
    denied_names: set[str]
    original_calls: set[str]
    session_allowed_names: set[str]
    knowledge_scope: str
    knowledge_question: str
    strict_knowledge: bool
    workspace_thread_id: str | None
    required_report_ids: list[int]
    required_artifact_suffixes: frozenset[str] | None
    input_content: str | list[dict]
    runtime_config: RuntimeRunConfig
    resume: bool
    resolve_tools: ToolResolver | None
    lease_seconds: int
    poll_seconds: float
    timeout_seconds: float | None
    skill_allowed_tools: dict[str, frozenset[str]] = field(default_factory=dict)
    model_usage: list[AIMessage] = field(default_factory=list)
    context_messages: list[BaseMessage] = field(default_factory=list)
    started: float | None = None
    deadline: float | None = None

    def build_middleware_config(self) -> AuthorizedToolsConfig:
        """基于本轮运行时上下文构造工具授权中间件配置。"""
        return AuthorizedToolsConfig(
            allowed_names={tool.name for tool in self.tools},
            sessions=self.sessions,
            run_id=self.run_id,
            lease_token=self.lease_token,
            tool_timeout_seconds=self.run.tool_timeout_seconds,
            max_total_tokens=self.run.max_total_tokens,
            max_estimated_cost=self.run.max_estimated_cost,
            cost_input_price=self.run.cost_input_price,
            cost_output_price=self.run.cost_output_price,
            skill_paths=frozenset(self.skill_files),
            tool_aliases=self.aliases,
            model_timeout_seconds=self.run.model_timeout_seconds,
            model_usage=self.model_usage,
            deferred_tools=self.deferred_tools,
            session_allowed_names=self.session_allowed_names,
            approved_call_ids=self.original_calls,
            provider_id=self.catalog_model.provider_id if self.catalog_model is not None else None,
            memory_context=ToolContext(self.sessions, self.run_id, self.run.owner_id, self.lease_token) if self.run.session_id is not None else None,
            tool_specs=self.tool_specs,
            skill_allowed_tools=self.skill_allowed_tools,
            owner_id=self.run.owner_id,
        )

    def publish_text_live(self) -> bool:
        """判断是否允许在流式阶段实时向外发布正文分片。"""
        return (
            not self.strict_knowledge
            and self.run.max_total_tokens is None
            and self.run.max_estimated_cost is None
            and self.required_artifact_suffixes is None
        )

    def should_emit_buffered_text(self) -> bool:
        """判断是否需要在终态校验通过后统一补发文本增量。"""
        return not self.publish_text_live()


@dataclass(slots=True)
class PreparedInvocation:
    """检查点对账完成后的图输入负载与历史消息基线。"""

    invocation: dict | Command
    previous_message_count: int


@dataclass(slots=True)
class LoopOutcome:
    """图执行退出且未发生中断或审批暂停时的轮次输出。"""

    checkpoint_id: str
    messages: list[BaseMessage]
    new_messages: list[BaseMessage]


@dataclass(slots=True)
class PostTurnDecision:
    """轮后处理器返回的内部重试指示。"""

    retry_invocation: dict | None = None


@dataclass(slots=True)
class FinalizeCheckResult:
    """终态交付阶段单次处理器核验结果。"""

    final_text: str
    failure_code: str | None = None


class PostTurnProcessor(Protocol):
    """轮后重试校验与终态交付改写插件协议。"""

    def allow_empty_final_text(self, ctx: RunExecutionContext) -> bool: ...

    async def before_finalize(self, ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None: ...

    async def on_finalize(self, db: AsyncSession, ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult: ...


async def _has_required_artifacts(db: AsyncSession, run_id: str, owner_id: int, suffixes: frozenset[str]) -> bool:
    """检查本轮暂存的模型产物是否覆盖用户要求的文件格式。"""
    filenames = (
        await db.scalars(
            select(Artifact.filename).where(
                Artifact.run_id == run_id,
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.state == ArtifactState.PENDING,
                Artifact.tool_result.is_(None),
                Artifact.is_deleted == 0,
                Artifact.status == 1,
                Artifact.publication_key.like("model-%"),
            ),
        )
    ).all()
    return bool(filenames) and suffixes <= {Path(filename).suffix.lower() for filename in filenames}


def _artifact_retry_tools_available(suffixes: frozenset[str], tools: list[BaseTool]) -> bool:
    """判断当前工具集合能否补救所要求格式的缺失产物。"""
    by_suffix = {
        ".txt": "create_text_artifact",
        ".md": "create_text_artifact",
        ".html": "create_text_artifact",
        ".json": "create_text_artifact",
        ".csv": "create_text_artifact",
        ".docx": "create_document_artifact",
        ".pdf": "create_document_artifact",
        ".xlsx": "create_spreadsheet_artifact",
        ".pptx": "create_presentation_artifact",
    }
    available = {tool.name for tool in tools}
    if not suffixes:
        return bool(available & set(by_suffix.values()))
    return {by_suffix[suffix] for suffix in suffixes} <= available


class ArtifactDeliveryProcessor:
    """处理产物与模板报告缺失时的一次同轮补救重试及终态交付验收。"""

    def allow_empty_final_text(self, _ctx: RunExecutionContext) -> bool:
        """文件产物交付校验不放行空助手正文。"""
        return False

    async def before_finalize(self, ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None:
        """首轮未交付所需格式产物且预算充足时构造系统内部纠正提示。"""
        async with ctx.sessions() as db:
            ctx.required_report_ids = await required_report_skill_ids(db, ctx.run_id)
        if ctx.required_report_ids:
            ctx.required_artifact_suffixes = (ctx.required_artifact_suffixes or frozenset()) | {".docx"}
        if attempt != 0 or ctx.resume or ctx.required_artifact_suffixes is None:
            return None
        async with ctx.sessions() as db:
            delivered = await _has_required_artifacts(
                db,
                ctx.run_id,
                ctx.run.owner_id,
                ctx.required_artifact_suffixes,
            ) and await required_report_delivered(db, ctx.run_id)
            current = await db.get(AgentRun, ctx.run_id)
        can_retry = (
            not delivered
            and current is not None
            and current.state == RunState.RUNNING
            and current.lease_token == ctx.lease_token
            and _artifact_retry_tools_available(ctx.required_artifact_suffixes, ctx.tools)
            and (current.max_model_calls is None or current.model_call_count + 2 <= current.max_model_calls)
            and (current.max_tool_calls is None or current.tool_call_count < current.max_tool_calls)
        )
        if not can_retry:
            return None
        formats = ", ".join(sorted(ctx.required_artifact_suffixes)) or "用户要求的文件格式"
        report_hint = (
            f"必须调用 render_skill_document，逐一交付 Skill {ctx.required_report_ids} 的模板报告。"
            if ctx.required_report_ids
            else ""
        )
        return PostTurnDecision(
            retry_invocation={
                "messages": [
                    {
                        "role": MessageRole.USER.value,
                        "content": (
                            "系统内部纠正提示（不是新的用户消息）：上一轮尚未交付满足本轮要求的文件。"
                            f"请调用文件生成工具交付 {formats} 文件，再给出最终回复；代码块不能代替文件。"
                            + report_hint
                        ),
                    },
                ],
            },
        )

    async def on_finalize(self, db: AsyncSession, ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult:
        """终态提交前确认所要求的文件和模板报告已经落库。"""
        if ctx.required_artifact_suffixes is not None and (
            not await _has_required_artifacts(db, ctx.run_id, ctx.run.owner_id, ctx.required_artifact_suffixes)
            or not await required_report_delivered(db, ctx.run_id)
        ):
            return FinalizeCheckResult(final_text=final_text, failure_code="artifact_required")
        return FinalizeCheckResult(final_text=final_text)


class StrictKnowledgeProcessor:
    """在严格仅知识库模式下于终态核实并改写最终答复。"""

    def allow_empty_final_text(self, ctx: RunExecutionContext) -> bool:
        """严格知识库模式下允许后续由已核验答案接管空回复。"""
        return ctx.strict_knowledge

    async def before_finalize(self, _ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None:
        """严格知识库核对只在终态事务阶段执行。"""
        return None

    async def on_finalize(self, db: AsyncSession, ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult:
        """严格知识库模式下按已审计检索结果核对最终文本。"""
        if not ctx.strict_knowledge:
            return FinalizeCheckResult(final_text=final_text)
        verified = await verified_knowledge_answer(db, ctx.run, ctx.knowledge_question, final_text)
        return FinalizeCheckResult(final_text=verified)


def default_post_turn_processors() -> tuple[PostTurnProcessor, ...]:
    """返回默认启用的轮后产物补救与严格知识库校验处理器序列。"""
    return (ArtifactDeliveryProcessor(), StrictKnowledgeProcessor())
