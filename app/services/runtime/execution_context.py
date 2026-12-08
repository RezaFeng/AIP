from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Protocol

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.tools import BaseTool
from langgraph.types import Command
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.run import RunRuntimeFailureReason, RunState
from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt
from app.services.knowledge.policy import verified_knowledge_answer
from app.services.runtime.context_engine import RuntimeRunConfig
from app.services.skills.reports import required_report_delivered, required_report_skill_ids
from app.services.tools.registry import ToolContext, ToolSpec

ModelResolver = Callable[[AsyncSession, AgentRun], Awaitable[BaseChatModel]]
ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable[tuple[list[BaseTool], dict[str, bool]]]]


@dataclass(frozen=True, slots=True)
class RunBudgets:
    tool_timeout_seconds: int
    model_timeout_seconds: int | None = None
    max_total_tokens: int | None = None
    recursion_limit: int = 9999
    tool_call_concurrency: int = 2
    lease_seconds: int = 30
    poll_seconds: float = 5.0
    execution_timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class RunAuthorizationSnapshot:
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
        assert self.owner_id is not None
        return ToolContext(sessions, self.run_id, self.owner_id, self.lease_token, settings=self.settings)


@dataclass(slots=True)
class RunExecutionContext:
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
    session_allowed_names: frozenset[str]
    knowledge_question: str
    required_report_ids: list[int]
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
        return self.context.run_id

    @property
    def lease_token(self) -> str:
        return self.context.lease_token

    @property
    def thread_id(self) -> str:
        return self.context.thread_id

    @property
    def workspace_thread_id(self) -> str | None:
        return self.context.workspace_thread_id

    @property
    def strict_knowledge(self) -> bool:
        return self.context.authorization.strict_knowledge

    @property
    def knowledge_scope(self) -> str:
        return self.context.authorization.knowledge_scope

    @property
    def tool_specs(self) -> Mapping[str, ToolSpec]:
        return self.context.authorization.tool_specs

    @property
    def lease_seconds(self) -> int:
        return self.context.budgets.lease_seconds

    @property
    def poll_seconds(self) -> float:
        return self.context.budgets.poll_seconds

    @property
    def timeout_seconds(self) -> float | None:
        return self.context.budgets.execution_timeout_seconds

    @property
    def settings(self) -> AppSettings:
        return self.context.settings

    def publish_text_live(self) -> bool:
        return not self.strict_knowledge and self.context.budgets.max_total_tokens is None

    def should_emit_buffered_text(self) -> bool:
        return not self.publish_text_live()


@dataclass(slots=True)
class PreparedInvocation:
    invocation: dict | Command
    previous_message_count: int


@dataclass(slots=True)
class LoopOutcome:
    checkpoint_id: str
    messages: list[BaseMessage]
    new_messages: list[BaseMessage]


@dataclass(slots=True)
class PostTurnDecision:
    retry_invocation: dict | None = None


@dataclass(slots=True)
class FinalizeCheckResult:
    final_text: str
    failure_code: str | None = None


class PostTurnProcessor(Protocol):
    def allow_empty_final_text(self, ctx: RunExecutionContext) -> bool: ...

    async def before_finalize(self, ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None: ...

    async def on_finalize(self, db: AsyncSession, ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult: ...


class SkillReportDeliveryProcessor:
    def allow_empty_final_text(self, _ctx: RunExecutionContext) -> bool:
        return False

    async def before_finalize(self, ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None:
        async with ctx.sessions() as db:
            ctx.required_report_ids = await required_report_skill_ids(db, ctx.run_id)
        if attempt != 0 or not ctx.required_report_ids:
            return None
        async with ctx.sessions() as db:
            delivered = await required_report_delivered(db, ctx.run_id)
            current = await db.get(AgentRun, ctx.run_id)
        has_render = any(tool.name == "render_skill_document" for tool in ctx.tools)
        can_retry = (
            not delivered
            and has_render
            and current is not None
            and current.state == RunState.RUNNING
            and current.lease_token == ctx.lease_token
            and (current.max_model_calls is None or current.model_call_count + 2 <= current.max_model_calls)
            and (current.max_tool_calls is None or current.tool_call_count < current.max_tool_calls)
        )
        if not can_retry:
            return None
        return PostTurnDecision(
            retry_invocation={
                "messages": [
                    {
                        "role": MessageRole.USER.value,
                        "content": (
                            f"系统内部纠正提示（不是新的用户消息）：当前已激活的 Skill 模板报告 {ctx.required_report_ids} 尚未生成。"
                            "请调用 render_skill_document 生成对应模板报告后再输出最终回复。"
                        ),
                    }
                ]
            }
        )

    async def on_finalize(self, db: AsyncSession, ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult:
        if ctx.required_report_ids and not await required_report_delivered(db, ctx.run_id):
            return FinalizeCheckResult(final_text=final_text, failure_code=RunRuntimeFailureReason.TOOL)
        return FinalizeCheckResult(final_text=final_text)


class StrictKnowledgeProcessor:
    def allow_empty_final_text(self, ctx: RunExecutionContext) -> bool:
        return ctx.strict_knowledge

    async def before_finalize(self, _ctx: RunExecutionContext, *, attempt: int) -> PostTurnDecision | None:
        return None

    async def on_finalize(self, db: AsyncSession, ctx: RunExecutionContext, final_text: str) -> FinalizeCheckResult:
        if not ctx.strict_knowledge:
            return FinalizeCheckResult(final_text=final_text)
        verified = await verified_knowledge_answer(db, ctx.run, ctx.knowledge_question, final_text)
        return FinalizeCheckResult(final_text=verified)


def default_post_turn_processors() -> tuple[PostTurnProcessor, ...]:
    return (SkillReportDeliveryProcessor(), StrictKnowledgeProcessor())
