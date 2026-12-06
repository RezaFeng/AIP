# -*- coding: utf-8 -*-
"""ask_user 运行期向用户发起结构化选择题确认的内置中断工具。"""

from langchain_core.tools import BaseTool, StructuredTool
from langgraph.types import interrupt

from app.core.enums.run import InterruptKind
from app.schemas.ask_user import ASK_USER_TOOL_NAME, AskUserOptionIn, AskUserQuestionIn
from app.services.tools.registry import ToolContext

ASK_USER_PROMPT_FRAGMENT = (
    "\n仅当缺少关键业务决策、存在多种可行方案需要用户拍板或确认核心偏好时，调用 ask_user 提出 1 个带 2 到 6 个明确选项的问题；"
    "禁止与其它工具并行调用 ask_user，常规问答或信息已足够时禁止滥用。"
)


def format_ask_user_answer(answer: object) -> str:
    """将用户从提问中断提交的结构化回答格式化为模型可读文本。"""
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
    """构建通过检查点中断挂起并接收用户选择恢复的 ask_user 工具。"""

    async def ask_user(
        question: str,
        options: list[AskUserOptionIn],
        allow_multiple: bool = False,
        allow_custom: bool = True,
        custom_placeholder: str | None = None,
    ) -> str:
        """在运行中途向用户发起单题选择题确认，挂起当前运行直到用户选择后继续。"""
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
        description="在运行中途缺少关键决策或需用户确认方案时，发出单题 2–6 个选项的选择题挂起运行并等待用户确认后继续。",
        args_schema=AskUserQuestionIn,
    )
    tool.handle_tool_error = True
    return tool
