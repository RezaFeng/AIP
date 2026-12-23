# -*- coding: utf-8 -*-
"""工具活动语义投影：将工具调用与 harness CapabilityEvent 合并为 AG-UI ACTIVITY_SNAPSHOT。"""

from collections.abc import Mapping
from typing import Any

from ag_ui.core import ActivitySnapshotEvent
from pydantic_ai.messages import CapabilityEvent, ToolCallPart
from pydantic_ai_harness.file_system import (
    MAX_EVENT_DIFF_CHARS,
    DirectoryCreatedEvent,
    DirectoryListedEvent,
    FileEditedEvent,
    FileReadEvent,
    FilesSearchedEvent,
    FileWrittenEvent,
)
from pydantic_ai_harness.shell import CommandFinishedEvent, CommandStartedEvent

from app.services.tools.definitions import canonical_tool_name, redact_sensitive_value, summarize_tool_call_activity

TOOL_ACTIVITY_TYPE = "agent.tool_activity"
_OPERATION_BY_CANONICAL: Mapping[str, str] = {
    "read_file": "read",
    "file_info": "read",
    "read_skill_file": "read",
    "write_file": "write",
    "present_files": "write",
    "edit_file": "edit",
    "list_directory": "list",
    "list_files": "list",
    "grep": "search",
    "search_tools": "search",
    "create_directory": "mkdir",
    "delete_workspace_file": "delete",
    "move_workspace_file": "move",
    "run_command": "command",
    "start_command": "command",
    "check_command": "command",
    "stop_command": "command",
}


def _count_diff_lines(diff: str) -> tuple[int, int]:
    additions = deletions = 0
    for line in diff.splitlines():
        if line.startswith("+") and not line.startswith("+++"):
            additions += 1
        elif line.startswith("-") and not line.startswith("---"):
            deletions += 1
    return additions, deletions


def _safe_args(part: ToolCallPart) -> dict[str, Any]:
    try:
        args = part.args_as_dict(raise_if_invalid=True)
    except (ValueError, AssertionError, TypeError):
        return {}
    return args if isinstance(args, dict) else {}


def _safe_redact(value: Any) -> Any:
    try:
        return redact_sensitive_value(value)
    except ValueError:
        return {}


def _capability_patch(event: CapabilityEvent) -> dict[str, Any] | None:
    if isinstance(event, FileReadEvent):
        return {"path": event.path}
    # FileEditedEvent 继承自 FileWrittenEvent，必须先匹配子类。
    if isinstance(event, FileEditedEvent):
        additions, deletions = _count_diff_lines(event.diff)
        return {
            "path": event.path,
            "diff": event.diff,
            "diffTruncated": bool(event.truncated),
            "additions": additions,
            "deletions": deletions,
        }
    if isinstance(event, FileWrittenEvent):
        return {"path": event.path}
    if isinstance(event, FilesSearchedEvent):
        return {
            "path": event.path,
            "pattern": event.pattern,
            "searchKind": event.search_kind,
            "matchCount": event.match_count,
            "truncated": bool(event.truncated),
        }
    if isinstance(event, DirectoryListedEvent):
        return {"path": event.path, "entryCount": event.entry_count}
    if isinstance(event, DirectoryCreatedEvent):
        return {"path": event.path}
    if isinstance(event, CommandStartedEvent):
        return {"command": event.command}
    if isinstance(event, CommandFinishedEvent):
        return {"exitCode": event.exit_code, "lineCount": event.line_count, "truncated": bool(event.truncated)}
    return None


class ToolActivityTracker:
    """按 tool_call_id 归并单次运行的工具活动摘要与语义详情。"""

    def __init__(self) -> None:
        self._items: dict[str, dict[str, Any]] = {}

    def _snapshot(self, call_id: str, item: Mapping[str, Any]) -> ActivitySnapshotEvent:
        redacted = _safe_redact(dict(item))
        return ActivitySnapshotEvent(
            message_id=f"tool-activity:{call_id}",
            activity_type=TOOL_ACTIVITY_TYPE,
            content=redacted if isinstance(redacted, dict) else {"toolCallId": call_id},
            replace=True,
        )

    def on_call_end(self, part: ToolCallPart) -> ActivitySnapshotEvent | None:
        call_id = part.tool_call_id
        if not call_id:
            return None
        raw_args = _safe_args(part)
        redacted_args = _safe_redact(raw_args)
        args_for_summary = redacted_args if isinstance(redacted_args, Mapping) else {}
        canon = canonical_tool_name(part.tool_name)
        seed: dict[str, Any] = {
            "toolCallId": call_id,
            "toolName": part.tool_name,
            "summary": summarize_tool_call_activity(part.tool_name, None, args_for_summary),
            "operation": _OPERATION_BY_CANONICAL.get(canon, "other"),
        }
        if canon == "write_file":
            if isinstance(path := raw_args.get("path") or raw_args.get("file_path"), str) and path:
                seed["path"] = path
            if isinstance(content := raw_args.get("content"), str):
                if len(content) > MAX_EVENT_DIFF_CHARS:
                    seed["content"] = content[:MAX_EVENT_DIFF_CHARS]
                    seed["contentTruncated"] = True
                else:
                    seed["content"] = content
                    seed["contentTruncated"] = False
        elif canon in ("run_command", "start_command"):
            if isinstance(cmd := raw_args.get("command") or raw_args.get("cmd"), str) and cmd:
                seed["command"] = cmd
        existing = self._items.get(call_id)
        item = {**seed, **existing} if existing is not None else seed
        # 补齐先于 call_end 到达的 capability 事件缺失的基础字段，但不覆盖其语义详情。
        item["toolCallId"] = call_id
        item["toolName"] = part.tool_name
        item["summary"] = seed["summary"]
        item["operation"] = seed["operation"]
        self._items[call_id] = item
        return self._snapshot(call_id, item)

    def on_capability(self, event: CapabilityEvent) -> ActivitySnapshotEvent | None:
        call_id = event.tool_call_id
        if not call_id or (patch := _capability_patch(event)) is None:
            return None
        item = self._items.get(call_id)
        if item is None:
            item = {"toolCallId": call_id}
            if event.tool_name:
                item["toolName"] = event.tool_name
            self._items[call_id] = item
        elif event.tool_name and "toolName" not in item:
            item["toolName"] = event.tool_name
        item.update(patch)
        return self._snapshot(call_id, item)
