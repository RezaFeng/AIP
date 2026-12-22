# -*- coding: utf-8 -*-
"""ToolActivityTracker 与 _ManagedAGUIEventStream ACTIVITY_SNAPSHOT 语义事件单元测试。"""

import pytest
from ag_ui.core import ActivitySnapshotEvent, EventType, RunAgentInput, ToolCallEndEvent
from pydantic_ai.messages import ToolCallPart
from pydantic_ai_harness.file_system import (
    MAX_EVENT_DIFF_CHARS,
    DirectoryCreatedEvent,
    DirectoryListedEvent,
    FileEditedEvent,
    FileReadEvent,
    FilesSearchedEvent,
    FileWrittenEvent,
)
from pydantic_ai_harness.shell import CommandFinishedEvent, CommandOutputEvent, CommandStartedEvent

from app.services.runtime.streaming.ag_ui import _ManagedAGUIEventStream, serialize_ag_ui_event
from app.services.runtime.streaming.tool_activity import TOOL_ACTIVITY_TYPE, ToolActivityTracker


def _make_stream() -> _ManagedAGUIEventStream:
    return _ManagedAGUIEventStream(
        run_input=RunAgentInput(thread_id="t1", run_id="r1", state={}, messages=[], tools=[], context=[], forwarded_props={}, protocol_version="1.0"),
        ag_ui_version="1.0.0",
        include_usage=True,
    )


def test_call_end_and_file_edited_merge_snapshot() -> None:
    tracker = ToolActivityTracker()
    call = ToolCallPart(tool_name="edit_file", args={"path": "src/a.py", "old_text": "x", "new_text": "y"}, tool_call_id="c1")
    snap = tracker.on_call_end(call)
    assert isinstance(snap, ActivitySnapshotEvent)
    assert snap.message_id == "tool-activity:c1"
    assert snap.activity_type == TOOL_ACTIVITY_TYPE
    assert snap.replace is True
    assert snap.content == {
        "toolCallId": "c1",
        "toolName": "edit_file",
        "summary": "编辑文件 a.py",
        "operation": "edit",
    }

    edited = FileEditedEvent(
        tool_call_id="c1",
        tool_name="edit_file",
        path="src/a.py",
        root_dir="/workspace",
        content_hash="abc123",
        diff="--- a/src/a.py\n+++ b/src/a.py\n@@ -1 +1 @@\n-x\n+y",
        truncated=False,
    )
    snap2 = tracker.on_capability(edited)
    assert isinstance(snap2, ActivitySnapshotEvent)
    assert snap2.message_id == "tool-activity:c1"
    assert snap2.replace is True
    assert snap2.content["summary"] == "编辑文件 a.py"
    assert snap2.content["operation"] == "edit"
    assert snap2.content["path"] == "src/a.py"
    assert snap2.content["diff"] == edited.diff
    assert snap2.content["diffTruncated"] is False
    assert snap2.content["additions"] == 1
    assert snap2.content["deletions"] == 1
    assert "rootDir" not in snap2.content
    assert "root_dir" not in snap2.content
    assert "contentHash" not in snap2.content
    assert "content_hash" not in snap2.content


def test_write_file_content_and_truncation() -> None:
    tracker = ToolActivityTracker()
    big = "a" * (MAX_EVENT_DIFF_CHARS + 50)
    call = ToolCallPart(tool_name="write_workspace_file", args={"path": "out/b.txt", "content": big}, tool_call_id="w1")
    snap = tracker.on_call_end(call)
    assert snap is not None
    assert snap.content["operation"] == "write"
    assert snap.content["summary"] == "写入文件 b.txt"
    assert snap.content["path"] == "out/b.txt"
    assert len(snap.content["content"]) == MAX_EVENT_DIFF_CHARS
    assert snap.content["contentTruncated"] is True

    written = FileWrittenEvent(tool_call_id="w1", path="out/b.txt", root_dir="/w", content_hash="h")
    snap2 = tracker.on_capability(written)
    assert snap2 is not None
    assert snap2.content["path"] == "out/b.txt"
    assert snap2.content["contentTruncated"] is True
    assert "diff" not in snap2.content


def test_capability_whitelist_and_redaction() -> None:
    tracker = ToolActivityTracker()

    read_snap = tracker.on_capability(FileReadEvent(tool_call_id="r1", path="docs/a.md", root_dir="/w", content_hash="h"))
    assert read_snap is not None and read_snap.content == {"toolCallId": "r1", "path": "docs/a.md"}

    search_snap = tracker.on_capability(
        FilesSearchedEvent(tool_call_id="s1", path="app", root_dir="/w", pattern="TODO", search_kind="content", match_count=3, truncated=True)
    )
    assert search_snap is not None
    assert search_snap.content == {
        "toolCallId": "s1",
        "path": "app",
        "pattern": "TODO",
        "searchKind": "content",
        "matchCount": 3,
        "truncated": True,
    }

    list_snap = tracker.on_capability(DirectoryListedEvent(tool_call_id="l1", path="app", root_dir="/w", entry_count=5))
    assert list_snap is not None and list_snap.content == {"toolCallId": "l1", "path": "app", "entryCount": 5}

    mkdir_snap = tracker.on_capability(DirectoryCreatedEvent(tool_call_id="m1", path="app/new", root_dir="/w"))
    assert mkdir_snap is not None and mkdir_snap.content == {"toolCallId": "m1", "path": "app/new"}

    start_snap = tracker.on_capability(CommandStartedEvent(tool_call_id="sh1", command="pytest -q", pid=99))
    assert start_snap is not None and start_snap.content == {"toolCallId": "sh1", "command": "pytest -q"}
    assert "pid" not in start_snap.content

    fin_snap = tracker.on_capability(
        CommandFinishedEvent(tool_call_id="sh1", pid=99, output_path="/tmp/o", status_path="/tmp/s", exit_code=0, truncated=False, line_count=12)
    )
    assert fin_snap is not None
    assert fin_snap.content == {"toolCallId": "sh1", "command": "pytest -q", "exitCode": 0, "lineCount": 12, "truncated": False}
    for hidden in ("pid", "outputPath", "output_path", "statusPath", "status_path"):
        assert hidden not in fin_snap.content

    assert tracker.on_capability(CommandOutputEvent(tool_call_id="sh1", text="chunk")) is None
    assert tracker.on_capability(FileReadEvent(tool_call_id=None, path="x", root_dir="/w", content_hash="h")) is None


def test_call_end_invalid_args_still_emits_fallback_summary() -> None:
    tracker = ToolActivityTracker()
    snap = tracker.on_call_end(ToolCallPart(tool_name="run_command", args="{not json", tool_call_id="bad1"))
    assert snap is not None
    assert snap.content["operation"] == "command"
    assert snap.content["summary"] == "执行终端命令"


@pytest.mark.anyio
async def test_managed_stream_emits_activity_after_tool_call_end() -> None:
    stream = _make_stream()
    call = ToolCallPart(tool_name="edit_file", args={"path": "a.py", "old_text": "1", "new_text": "2"}, tool_call_id="c1")
    events = [ev async for ev in stream.handle_tool_call_end(call)]
    assert len(events) == 2
    assert isinstance(events[0], ToolCallEndEvent)
    assert isinstance(events[1], ActivitySnapshotEvent)
    serialized = serialize_ag_ui_event(events[1])
    assert serialized["type"] == EventType.ACTIVITY_SNAPSHOT.value
    assert serialized["messageId"] == "tool-activity:c1"
    assert serialized["activityType"] == TOOL_ACTIVITY_TYPE
    assert serialized["replace"] is True

    cap_events = [
        ev
        async for ev in stream.handle_capability_event(
            FileEditedEvent(
                tool_call_id="c1",
                path="a.py",
                root_dir="/w",
                content_hash="h",
                diff="--- a/a.py\n+++ b/a.py\n@@ -1 +1 @@\n-1\n+2",
                truncated=False,
            )
        )
    ]
    assert len(cap_events) == 1
    assert isinstance(cap_events[0], ActivitySnapshotEvent)
    assert cap_events[0].content["additions"] == 1
    assert cap_events[0].content["deletions"] == 1
    assert cap_events[0].content["summary"] == "编辑文件 a.py"
