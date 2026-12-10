# -*- coding: utf-8 -*-
"""ask_user 提问中断的结构化问题、回答契约及校验函数。"""

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

ASK_USER_TOOL_NAME = "ask_user"


class AskUserOptionIn(BaseModel):
    """向用户展示的单个候选项。"""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    label: str = Field(min_length=1, max_length=80, description="选项标题", examples=["按月汇总"])
    description: str | None = Field(default=None, max_length=200, description="可选的简短说明", examples=["输出自然月维度统计表"])


class AskUserQuestionIn(BaseModel):
    """ask_user 中断向用户发起的单题结构化提问。"""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    question: str = Field(min_length=1, max_length=500, description="向用户提出的明确问题", examples=["请选择报表汇总维度"])
    options: list[AskUserOptionIn] = Field(
        min_length=2,
        max_length=6,
        description="供用户选择的 2 到 6 个预设选项",
        examples=[[{"label": "按月汇总"}, {"label": "按季度汇总"}]],
    )
    allow_multiple: bool = Field(default=False, description="是否允许多选", examples=[False])
    allow_custom: bool = Field(default=True, description="是否允许填写补充说明", examples=[True])
    custom_placeholder: str | None = Field(default=None, max_length=100, description="可选的自定义输入提示文本", examples=["输入其他时间范围"])

    @field_validator("options")
    @classmethod
    def _unique_labels(cls, value: list[AskUserOptionIn]) -> list[AskUserOptionIn]:
        seen: set[str] = set()
        for item in value:
            if item.label in seen:
                raise ValueError("选项标题不能重复")
            seen.add(item.label)
        return value


class AskUserAnswerIn(BaseModel):
    """用户提交给 ask_user 提问中断的结构化回答。"""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    selected: list[str] = Field(default_factory=list, max_length=6, description="已选中的选项标题列表", examples=[["按月汇总"]])
    custom_text: str | None = Field(default=None, max_length=2000, description="可选的自定义补充文本", examples=["同时附带同比数据"])


def validate_ask_user_answer(question: dict | None, raw_answer: dict | None) -> dict:
    """对照已持久化的问题契约校验并规范化用户回答。"""
    if not isinstance(question, dict) or not isinstance(raw_answer, dict):
        raise ValueError("提问或回答格式无效")
    try:
        parsed_q = AskUserQuestionIn.model_validate(question)
        parsed_a = AskUserAnswerIn.model_validate(raw_answer)
    except ValidationError as exc:
        raise ValueError("提问或回答格式无效") from exc

    allowed_labels = {item.label for item in parsed_q.options}
    selected = list(dict.fromkeys(item.strip() for item in parsed_a.selected if item.strip()))
    if any(item not in allowed_labels for item in selected):
        raise ValueError("包含无效的选项")
    if not parsed_q.allow_multiple and len(selected) > 1:
        raise ValueError("当前问题仅支持单选")
    custom_text = (parsed_a.custom_text or "").strip() or None
    if not parsed_q.allow_custom and custom_text is not None:
        raise ValueError("当前问题不支持填写自定义说明")
    if not selected and custom_text is None:
        raise ValueError("请至少选择一个选项或填写补充说明")
    return {
        "selected": selected,
        "custom_text": custom_text,
    }
