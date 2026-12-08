from langchain_core.tools import BaseTool, StructuredTool
from langgraph.types import interrupt

from app.core.enums.run import InterruptKind
from app.schemas.ask_user import ASK_USER_TOOL_NAME, AskUserOptionIn, AskUserQuestionIn
from app.services.tools.registry import ToolContext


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


def ask_user_tool(_context: ToolContext) -> BaseTool:

    async def ask_user(
        question: str,
        options: list[AskUserOptionIn],
        allow_multiple: bool = False,
        allow_custom: bool = True,
        custom_placeholder: str | None = None,
    ) -> str:
        parsed = AskUserQuestionIn(
            question=question,
            options=options,
            allow_multiple=allow_multiple,
            allow_custom=allow_custom,
            custom_placeholder=custom_placeholder,
        )
        response = interrupt(
            {
                "kind": str(InterruptKind.USER_QUESTION),
                **parsed.model_dump(mode="json"),
            },
        )
        return format_ask_user_answer(response)

    tool = StructuredTool.from_function(
        coroutine=ask_user,
        name=ASK_USER_TOOL_NAME,
        description=(
            "在运行中途向用户提出单题 2–6 个选项的选择题，挂起当前运行并等待用户确认后继续。\n"
            "调用约束：本工具必须独占单轮单独调用，严禁在同一响应中与任何其他工具（包括 update_task_list）并行发起，也不可单轮连续发起多个 ask_user。\n"
            "何时使用：仅当用户的选择会实质性改变后续方案、存在难以逆转的高风险确认、或存在无法自行消解的关键业务歧义时调用。\n"
            "何时跳过：存在常规默认做法、或可通过上下文与工具自行核实的事实，切勿打断用户，应直接采用合理默认方案并在回复中注明假设后继续推进。"
        ),
        args_schema=AskUserQuestionIn,
    )
    tool.handle_tool_error = True
    return tool
