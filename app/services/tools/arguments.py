import json
from itertools import islice

from jsonschema import Draft202012Validator
from langchain_core.tools import ToolException

from app.core.enums.tool import ToolFeedbackFailure

MAX_ARGUMENT_ISSUES = 8


class MCPToolError(ToolException):
    pass


MCPReadToolError = MCPToolError


class MCPCallTimeoutError(ToolException):
    pass


class ScriptInputToolError(ToolException):
    pass


class ToolArgumentsError(ToolException):
    pass


def validate_tool_arguments(schema: dict, arguments: dict) -> None:
    errors = list(islice(Draft202012Validator(schema).iter_errors(arguments), MAX_ARGUMENT_ISSUES + 1))
    if not errors:
        return
    issues = []
    for error in errors[:MAX_ARGUMENT_ISSUES]:
        issue = {
            "path": "/" + "/".join(str(part)[:80].replace("~", "~0").replace("/", "~1") for part in error.absolute_path)[:256],
            "rule": str(error.validator)[:64],
        }
        if error.validator == "required" and isinstance(error.instance, dict):
            issue["missing_fields"] = [str(field)[:80] for field in error.validator_value if field not in error.instance][:MAX_ARGUMENT_ISSUES]
        issues.append(issue)
    raise ToolArgumentsError(
        json.dumps(
            {
                "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                "message": "工具尚未执行。请根据工具输入 Schema 补齐或修正参数，使用新的调用 ID 再调用；不要编造缺失的业务数据。",
                "retryable": True,
                "issues": issues,
                "truncated": len(errors) > MAX_ARGUMENT_ISSUES,
            },
            ensure_ascii=False,
        ),
    )


def tool_argument_error_content(error: ToolException) -> str:
    if not isinstance(error, (ToolArgumentsError, ScriptInputToolError, MCPToolError, MCPCallTimeoutError)):
        raise error
    return str(error)


def is_tool_argument_error(content: object) -> bool:
    if not isinstance(content, str) or len(content) > 16 * 1024:
        return False
    try:
        payload = json.loads(content)
    except (ValueError, TypeError):
        return False
    return isinstance(payload, dict) and payload.get("error") == ToolFeedbackFailure.INVALID_ARGUMENTS and payload.get("retryable") is True


def is_confirmed_tool_error(content: object) -> bool:
    if not isinstance(content, str) or len(content) > 16 * 1024:
        return False
    try:
        payload = json.loads(content)
    except (ValueError, TypeError):
        return False
    return isinstance(payload, dict) and payload.get("error") == ToolFeedbackFailure.REMOTE_ERROR and payload.get("confirmed_failure") is True
