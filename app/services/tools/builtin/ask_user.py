from collections.abc import Mapping, Sequence
from typing import Any

from pydantic_ai.exceptions import CallDeferred
from pydantic_ai.tools import Tool
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import InterruptKind, RunCallKind
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.run import AgentRun
from app.schemas.ask_user import ASK_USER_TOOL_NAME, AskUserQuestionIn
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_native_tool,
    register_deferred_resume_formatter,
    supports_tools,
)

ASK_USER_CATALOG_ENTRY = ToolCatalogEntry(
    model_name=ASK_USER_TOOL_NAME,
    display_name="向用户确认",
    description="在缺少关键决策时向用户发起单题选项确认并挂起等待恢复",
    tier="system",
)


def format_ask_user_answer(answer: object) -> str:
    if not isinstance(answer, dict):
        return f"用户已确认：{answer}"
    selected = [str(item).strip() for item in (answer.get("selected") or []) if str(item).strip()]
    custom_text = str(answer.get("custom_text") or "").strip()
    parts: list[str] = []
    if selected:
        parts.append("已选择：" + "、".join(selected))
    if custom_text:
        parts.append("补充说明：" + custom_text)
    return "；".join(parts) if parts else "用户未填写有效选项"


def format_ask_user_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    del payload
    return format_ask_user_answer(resolution.get("answer"))


def register_ask_user_resume_formatter() -> None:
    register_deferred_resume_formatter(InterruptKind.USER_QUESTION, format_ask_user_resume_result)


def ask_user_tool(context: ToolContext) -> Tool[Any]:
    async def ask_user(_ctx: ToolContext, args: dict[str, Any]) -> str:
        parsed = AskUserQuestionIn.model_validate(args)
        raise CallDeferred(
            metadata={
                "interrupt_kind": InterruptKind.USER_QUESTION.value,
                "payload": parsed.model_dump(mode="json"),
            },
            kind="question",
        )

    return make_native_tool(
        name=ASK_USER_TOOL_NAME,
        description=(
            "在运行中途向用户提出单题 2–6 个选项的选择题，挂起当前运行并等待用户确认后继续。\n"
            "调用约束：本工具必须独占单轮单独调用，严禁在同一响应中与任何其他工具（包括 update_task_list）并行发起，也不可单轮连续发起多个 ask_user。\n"
            "何时使用：仅当用户的选择会实质性改变后续方案、存在难以逆转的高风险确认、或存在无法自行消解的关键业务歧义时调用。\n"
            "何时跳过：存在常规默认做法、或可通过上下文与工具自行核实的事实，切勿打断用户，应直接采用合理默认方案并在回复中注明假设后继续推进。"
        ),
        handler=ask_user,
        args_model=AskUserQuestionIn,
        base_context=context,
    )


class AskUserToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (ASK_USER_CATALOG_ENTRY,)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if run.automation_id is not None:
            return ()
        if not supports_tools(context.model):
            return ()
        return (
            ToolSpec(
                name=ASK_USER_CATALOG_ENTRY.model_name,
                factory=ask_user_tool,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.TOOL,
                display_name=ASK_USER_CATALOG_ENTRY.display_name,
                consumes_tool_budget=False,
                uses_execution_slot=False,
                exclusive_scope="turn",
            ),
        )


register_ask_user_resume_formatter()
