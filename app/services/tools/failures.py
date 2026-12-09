import asyncio
import httpx
import json
from langchain_core.tools import ToolException

from app.core.enums.run import FAILURE_MESSAGES, RunCallFailure, call_failure_message
from app.core.enums.tool import ToolFeedbackFailure
from app.services.tools.execution import ScriptInputToolError, ToolArgumentsError, request_not_sent
from app.services.tools.sandbox.resources import SandboxConfigurationError, SandboxExecutionError


class ToolExecutionError(Exception):
    pass


def tool_result_failure(content: object) -> RunCallFailure:
    if isinstance(content, str) and len(content) <= 16 * 1024:
        try:
            payload = json.loads(content)
        except (ValueError, TypeError):
            payload = None
        if isinstance(payload, dict):
            code = payload.get("error")
            if isinstance(code, str) and code in set(ToolFeedbackFailure):
                return RunCallFailure(code)
    return RunCallFailure.EXECUTION_ERROR


def tool_exception_failure(error: BaseException) -> RunCallFailure:
    if request_not_sent(error) and isinstance(error.__cause__, Exception):
        return tool_exception_failure(error.__cause__)
    if type(error).__name__ == "McpSessionLostError":
        return RunCallFailure.CONNECTION_FAILED
    if isinstance(error, BaseExceptionGroup):
        reasons = {tool_exception_failure(item) for item in error.exceptions}
        return next(iter(reasons)) if len(reasons) == 1 else RunCallFailure.EXECUTION_ERROR
    if isinstance(error, (TimeoutError, httpx.TimeoutException)):
        return RunCallFailure.TIMEOUT
    if isinstance(error, asyncio.CancelledError):
        return RunCallFailure.INTERRUPTED
    if isinstance(error, PermissionError):
        return RunCallFailure.PERMISSION_DENIED
    if isinstance(error, ToolArgumentsError):
        return RunCallFailure.INVALID_ARGUMENTS
    if isinstance(error, ScriptInputToolError):
        return RunCallFailure.INPUT_REJECTED
    if isinstance(error, ToolException):
        return tool_result_failure(str(error))
    if isinstance(error, SandboxExecutionError):
        return error.failure_code
    if isinstance(error, SandboxConfigurationError):
        return RunCallFailure.CONFIGURATION_ERROR
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        if status in (401, 403):
            return RunCallFailure.AUTHENTICATION_FAILED
        return RunCallFailure.RATE_LIMITED if status == 429 else RunCallFailure.REMOTE_ERROR
    if isinstance(error, (httpx.TransportError, ConnectionError)):
        return RunCallFailure.CONNECTION_FAILED
    if isinstance(error, ValueError):
        known = {
            "脚本执行失败": RunCallFailure.SCRIPT_FAILED,
            "脚本必须输出一个 JSON 值": RunCallFailure.INVALID_OUTPUT,
            "脚本输出超过 64 KiB": RunCallFailure.RESPONSE_LIMIT,
            "MCP 结果超过 64 KiB": RunCallFailure.RESPONSE_LIMIT,
            "MCP 传输超过接收字节上限": RunCallFailure.RESPONSE_LIMIT,
            "MCP 响应编码或声明长度超过接收限制": RunCallFailure.RESPONSE_LIMIT,
            "MCP 工具结构已变化，请发布新版本": RunCallFailure.TOOL_CHANGED,
            "MCP 工具执行失败": RunCallFailure.REMOTE_ERROR,
            "MCP 凭据未授权共享": RunCallFailure.PERMISSION_DENIED,
            "Tool 授权已失效": RunCallFailure.PERMISSION_DENIED,
        }
        return known.get(str(error), RunCallFailure.EXECUTION_ERROR)
    return RunCallFailure.EXECUTION_ERROR
