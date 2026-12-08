from langchain_core.tools import BaseTool, StructuredTool
from langgraph.types import interrupt

from app.core.enums.run import InterruptKind
from app.schemas.ask_user import ASK_USER_TOOL_NAME, AskUserOptionIn, AskUserQuestionIn
from app.services.tools.registry import ToolContext


ASK_USER_PROMPT_FRAGMENT = ""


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
            "在运行中途提出单题 2–6 个选项的选择题以挂起并等待用户决策。"
            "仅用于用户的回答会实质性改变下一步行动的关键分叉或高风险确认；"
            "切勿用于存在常规默认做法、或可通过现有上下文与工具自行核实的事实——此类情形请直接采用合理默认方案、在回复中说明并继续推进。"
        ),
        args_schema=AskUserQuestionIn,
    )
    tool.handle_tool_error = True
    return tool
