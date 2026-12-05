# -*- coding: utf-8 -*-
"""文本运行不可变上下文、执行状态对象与轮后交付处理器。"""

from collections.abc import Awaitable, Callable, Mapping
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

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.settings import AppSettings
from app.models.agent_run import AgentRun
from app.models.artifact import Artifact
from app.models.model_catalog import ModelCatalog
from app.models.run_interrupt import RunInterrupt
from app.services.knowledge_policy import verified_knowledge_answer
from app.services.runtime_adapter import RuntimeRunConfig
from app.services.skill_reports import required_report_delivered, required_report_skill_ids
from app.services.tool_registry import ToolContext, ToolSpec

ModelResolver = Callable[[AsyncSession, AgentRun], Awaitable[BaseChatModel]]
ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[tuple[list[BaseTool], dict[str, bool]]]]


@dataclass(frozen=True, slots=True)
class RunBudgets:
    """运行领取后冻结的超时、预算、并发与租约阈值。"""

    tool_timeout_seconds: int
    model_timeout_seconds: int | None = None
    max_total_tokens: int | None = None
    max_estimated_cost: Decimal | None = None
    cost_input_price: Decimal | None = None
    cost_output_price: Decimal | None = None
    recursion_limit: int = 9999
    tool_call_concurrency: int = 2
    lease_seconds: int = 30
    poll_seconds: float = 5.0
    execution_timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class RunAuthorizationSnapshot:
    """运行领取后冻结的授权工具、别名、Skill 权限与知识范围快照。"""

    allowed_names: frozenset[str] = frozenset()
    tool_specs: Mapping[str, ToolSpec] = field(default_factory=dict)
    tool_aliases: Mapping[str, str] = field(default_factory=dict)
    skill_paths: frozenset[str] = frozenset()
    skill_allowed_tools: Mapping[str, frozenset[str]] = field(default_factory=dict)
    deferred_tools: Mapping[str, BaseTool] = field(default_factory=dict)
    strict_knowledge: bool = False
    knowledge_scope: str = ""


@dataclass(frozen=True, slots=True)
class RunContext:
    """在执行期准备阶段一次组装并贯穿整轮运行的不可变上下文。"""

    run_id: str
    owner_id: int | None
    lease_token: str
    thread_id: str
    session_id: str | None = None
    agent_id: int | None = None
    workspace_thread_id: str | None = None
    provider_id: int | None = None
    budgets: RunBudgets = field(default_factory=lambda: RunBudgets(tool_timeout_seconds=120))
    authorization: RunAuthorizationSnapshot = field(default_factory=RunAuthorizationSnapshot)
    settings: AppSettings = field(default_factory=AppSettings)

    def tool_context(self, sessions: async_sessionmaker[AsyncSession]) -> ToolContext:
        """基于本轮不可变运行上下文构建绑定同配置的工具上下文。"""
        assert self.owner_id is not None
        return ToolContext(sessions, self.run_id, self.owner_id, self.lease_token, settings=self.settings)


@dataclass(slots=True)
class RunExecutionContext:
    """封装不可变 RunContext 与图循环、恢复、交付阶段的可变执行态。"""

    context: RunContext
    sessions: async_sessionmaker[AsyncSession]
    run: AgentRun
    model: BaseChatModel
    catalog_model: ModelCatalog | None
    tools: list[BaseTool]
    interrupt_on: dict[str, bool]
    skill_files: dict[str, str]
    interrupt: RunInterrupt | None
    denied_names: set[str]
    original_calls: set[str]
    session_allowed_names: set[str]
    knowledge_question: str
    required_report_ids: list[int]
    required_artifact_suffixes: frozenset[str] | None
    input_content: str | list[dict]
    runtime_config: RuntimeRunConfig
    resume: bool
    resolve_tools: ToolResolver | None
    model_usage: list[AIMessage] = field(default_factory=list)
    context_messages: list[BaseMessage] = field(default_factory=list)
    started: float | None = None
    deadline: float | None = None

    @property
    def run_id(self) -> str:
        """返回当前运行唯一标识。"""
        return self.context.run_id

    @property
    def lease_token(self) -> str:
        """返回当前运行租约令牌。"""
        return self.context.lease_token

    @property
    def thread_id(self) -> str:
        """返回检查点线程标识。"""
        return self.context.thread_id

    @property
    def workspace_thread_id(self) -> str | None:
        """返回关联工作区主对话线程标识。"""
        return self.context.workspace_thread_id

    @property
    def strict_knowledge(self) -> bool:
        """返回是否启用仅知识库回答约束。"""
        return self.context.authorization.strict_knowledge

    @property
    def knowledge_scope(self) -> str:
        """返回本轮授权知识库目录摘要。"""
        return self.context.authorization.knowledge_scope

    @property
    def tool_specs(self) -> Mapping[str, ToolSpec]:
        """返回本轮已解析的工具规格映射。"""
        return self.context.authorization.tool_specs

    @property
    def lease_seconds(self) -> int:
        """返回租约续期周期秒数。"""
        return self.context.budgets.lease_seconds

    @property
    def poll_seconds(self) -> float:
        """返回租约监控轮询间隔秒数。"""
        return self.context.budgets.poll_seconds

    @property
    def timeout_seconds(self) -> float | None:
        """返回整轮执行保护超时秒数。"""
        return self.context.budgets.execution_timeout_seconds

    @property
    def settings(self) -> AppSettings:
        """返回本轮冻结的全领域配置快照。"""
        return self.context.settings

    def publish_text_live(self) -> bool:
        """判断是否允许在流式阶段实时向外发布正文分片。"""
        return (
            not self.strict_knowledge
            and self.context.budgets.max_total_tokens is None
            and self.context.budgets.max_estimated_cost is None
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
    available = {tool.name for tool in tools}
    if "execute_python" in available:
        return True
    if suffixes <= {".docx"} and "render_skill_document" in available:
        return True
    return False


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
                            f"请调用 execute_python 将 {formats} 文件写入 /output/（若有固定报告模板则调用 render_skill_document），"
                            "再给出最终回复；代码块不能代替文件。"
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
