import ast
import asyncio
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import MessageRole
from app.core.enums.run import RunCallKind, RunEventType, RunState
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, AgentRunPublicHistory
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from app.services.runs.queries import load_run_calls
from app.services.runs.streaming import ag_ui as ag_ui_module
from app.services.runs.streaming.ag_ui import RunProjection, register_ag_ui_delivery_hook

ROOT = Path(__file__).resolve().parent.parent


def test_runs_package_has_no_framework_or_upper_domain_imports() -> None:
    runs_dir = ROOT / "app" / "services" / "runs"
    assert not (runs_dir / "approval.py").exists()
    forbidden = (
        "langchain_core",
        "langgraph",
        "app.services.workspace",
        "app.models.workspace",
        "app.services.sessions",
    )
    violations: list[str] = []
    for path in sorted(runs_dir.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(ROOT)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if any(alias.name == p or alias.name.startswith(f"{p}.") for p in forbidden):
                        violations.append(f"{rel}:{node.lineno} -> {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                if any(node.module == p or node.module.startswith(f"{p}.") for p in forbidden):
                    violations.append(f"{rel}:{node.lineno} -> {node.module}")
    assert not violations, "\n".join(violations)


def test_complete_run_projects_terminal_history_in_single_pass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from app.services.runs.events import append_text_delta

    register_ag_ui_delivery_hook()
    projection_calls = 0
    original_load = ag_ui_module.load_projection

    async def counted_load(*args, **kwargs):
        nonlocal projection_calls
        projection_calls += 1
        return await original_load(*args, **kwargs)

    monkeypatch.setattr(ag_ui_module, "load_projection", counted_load)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'single_pass.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="x", role="user", status=1, is_deleted=0))
                run = await create_run(db, 1, input_text="hello")
                claimed = await claim_run(db, run.id)
                await append_text_delta(db, run.id, claimed.lease_token, "final answer")
                await complete_run(db, run.id, claimed.lease_token, final_text="final answer")
            assert projection_calls == 1
            async with sessions() as db:
                msg = await db.scalar(
                    select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT)
                )
                cached = await db.get(AgentRunPublicHistory, run.id)
                assert msg is not None and msg.ag_ui_message_id
                assert cached is not None
                assistant_ids = [item["id"] for item in cached.messages if item.get("role") == "assistant"]
                assert msg.ag_ui_message_id in assistant_ids
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_ag_ui_projection_normalizes_naive_and_utc_timestamps() -> None:
    run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), state=RunState.RUNNING, version=1)
    naive_shanghai = datetime(2026, 12, 9, 10, 0, 0)
    aware_utc = datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc)
    proj_naive = RunProjection(run)
    proj_utc = RunProjection(run)
    ev_naive = AgentRunEvent(run_id=run.id, sequence=1, protocol_version=1, event_type=RunEventType.STATE, state=RunState.QUEUED, create_time=naive_shanghai)
    ev_utc = AgentRunEvent(run_id=run.id, sequence=1, protocol_version=1, event_type=RunEventType.STATE, state=RunState.QUEUED, create_time=aware_utc)
    frames_naive = proj_naive.feed(ev_naive)
    frames_utc = proj_utc.feed(ev_utc)
    assert frames_naive[0]["event"]["timestamp"] == frames_utc[0]["event"]["timestamp"]


def test_public_call_identity_honors_recorded_display_name_and_strict_mcp_prefix(tmp_path: Path) -> None:
    from app.services.runs.events import append_tool_event, resolve_public_call_identity

    assert resolve_public_call_identity("read_workspace_file", {"call_kind": "tool", "display_name": "读取工作区文件"}) == (
        RunCallKind.TOOL,
        "读取工作区文件",
    )
    assert resolve_public_call_identity("check_mcp_health", None) == (RunCallKind.TOOL, "check_mcp_health")
    assert resolve_public_call_identity("mcp_4_list_tickets", None) == (RunCallKind.MCP, "mcp_4_list_tickets")

    run = AgentRun(id=str(uuid4()), owner_id=1, thread_id=str(uuid4()), state=RunState.RUNNING, version=1)
    proj = RunProjection(run)
    proj.start()
    proj.activity(str(uuid4()), "check_mcp_health", "running")
    activity_frame = next(frame for frame in proj.output if frame["event"]["type"] == "ACTIVITY_SNAPSHOT")
    assert activity_frame["event"]["content"]["kind"] == "tool"

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'calls_ssot.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="x", role="user", status=1, is_deleted=0))
                created = await create_run(db, 1, input_text="hi")
                claimed = await claim_run(db, created.id)
                call_id = str(uuid4())
                await append_tool_event(
                    db,
                    created.id,
                    claimed.lease_token,
                    RunEventType.TOOL_STARTED,
                    call_id,
                    "read_workspace_file",
                    call_kind=RunCallKind.TOOL,
                    display_name="读取工作区文件",
                )
            async with sessions() as db:
                calls = await load_run_calls(db, 1, [created.id])
                assert calls[created.id][0].name == "读取工作区文件"
                assert calls[created.id][0].kind == RunCallKind.TOOL
        finally:
            await engine.dispose()

    asyncio.run(exercise())
