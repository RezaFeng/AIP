import ast
import asyncio
from decimal import Decimal
from pathlib import Path
from typing import Any

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import ToolException, tool
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.models.session import AgentSession
from app.services.runtime.approval_policy import denied_in_run
from app.services.runtime.context_engine import (
    STATIC_DYNAMIC_TOOL_THRESHOLD,
    mask_old_tool_observations,
)
from app.services.runtime.executor import execute_text_run
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.manager import create_run
from app.services.runtime.task_list import task_list_tool
from app.services.tools.registry import ToolContext, ToolSpec, attach_tool_spec


class ScriptedChatModel(FakeMessagesListChatModel):
    seen_messages: list[list[Any]] = []
    bound_tool_names: list[list[str]] = []

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        self.bound_tool_names.append([getattr(item, "name", "") for item in tools])
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.seen_messages.append(list(messages))
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


def test_app_has_zero_deepagents_or_high_level_langchain_imports() -> None:
    root = Path(__file__).resolve().parents[1] / "app"
    violations: list[str] = []
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "deepagents" or alias.name.startswith("deepagents.") or alias.name == "langchain" or alias.name.startswith("langchain."):
                        violations.append(f"{path}:{node.lineno} -> {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                mod = node.module
                if mod == "deepagents" or mod.startswith("deepagents.") or mod == "langchain" or mod.startswith("langchain."):
                    violations.append(f"{path}:{node.lineno} -> {mod}")
    assert not violations, "\n".join(violations)


def test_observation_masking_masks_old_tool_messages_and_keeps_recent_six() -> None:
    messages: list[Any] = [HumanMessage(content="start")]
    for idx in range(8):
        messages.append(
            ToolMessage(
                content=("A" * 2000) + f"-payload-{idx}",
                tool_call_id=f"tc-{idx}",
                name="mcp_fetch",
            )
        )
    masked = mask_old_tool_observations(messages, input_budget=2000)
    tool_msgs = [m for m in masked if isinstance(m, ToolMessage)]
    assert len(tool_msgs) == 8
    assert len(tool_msgs[0].content) < 400
    assert len(tool_msgs[1].content) < 400
    for recent in tool_msgs[2:]:
        assert len(recent.content) >= 2000
    assert STATIC_DYNAMIC_TOOL_THRESHOLD == 20


def test_control_plane_task_list_runs_before_sibling_approval_interrupt(tmp_path: Path) -> None:
    db_path = tmp_path / "control-plane.db"
    ckpt_path = tmp_path / "checkpoints.sqlite"
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(checkpoint_sqlite_path=ckpt_path, secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-1", owner_id=1, agent_id=1, thread_id="t-1", title="demo"))
                run = await create_run(
                    db,
                    1,
                    input_text="run multi step task",
                    agent_id=1,
                    session_id="s-1",
                    thread_id="t-1",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )

            executed_writes: list[str] = []

            async def resolve_tools(_db, active_run: AgentRun):
                ctx = ToolContext(sessions, active_run.id, active_run.owner_id, active_run.lease_token, settings=settings)
                tl_tool = task_list_tool(ctx)
                attach_tool_spec(
                    tl_tool,
                    ToolSpec(
                        name="update_task_list",
                        factory=task_list_tool,
                        enabled=lambda current: current.id == active_run.id,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                        consumes_tool_budget=False,
                        uses_execution_slot=False,
                    ),
                )

                @tool("mcp_write_record", description="写入外部记录")
                async def mcp_write_record(project_id: str) -> str:
                    executed_writes.append(project_id)
                    return f"written:{project_id}"

                attach_tool_spec(
                    mcp_write_record,
                    ToolSpec(
                        name="mcp_write_record",
                        factory=lambda _c: mcp_write_record,
                        enabled=lambda current: current.id == active_run.id,
                        requires_approval=True,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                    ),
                )
                return [tl_tool, mcp_write_record], {"mcp_write_record": True}

            model_turn1 = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-tl-1",
                                "name": "update_task_list",
                                "args": {
                                    "tasks": [
                                        {"id": "step-1", "title": "写入记录", "status": "in_progress"},
                                        {"id": "step-2", "title": "总结结果", "status": "pending"},
                                    ]
                                },
                            },
                            {
                                "id": "call-mcp-1",
                                "name": "mcp_write_record",
                                "args": {"project_id": "proj-9"},
                            },
                        ],
                    ),
                ]
            )

            paused = await execute_text_run(
                sessions,
                run.id,
                model_turn1,
                ckpt_path,
                resolve_tools=resolve_tools,
                settings=settings,
            )
            assert paused.state == RunState.INTERRUPTED
            assert executed_writes == []
            assert paused.task_list is not None
            assert paused.task_list["items"][0]["status"] == "in_progress"

            async with sessions() as db:
                tl_events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.TASK_LIST_UPDATED,
                        )
                    )
                ).all()
                assert len(tl_events) == 1
                interrupt_row = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id))
                assert interrupt_row is not None
                assert interrupt_row.kind == InterruptKind.TOOL_APPROVAL
                assert interrupt_row.state == InterruptState.PENDING

            async with sessions.begin() as db:
                await resolve_interrupt(
                    db,
                    run.id,
                    1,
                    InterruptDecision.APPROVE,
                    expected_interrupt_id=interrupt_row.id,
                    settings=settings.mcp,
                )

            model_resume = ScriptedChatModel(
                responses=[
                    AIMessage(content="所有步骤已完成。"),
                ]
            )
            completed = await execute_text_run(
                sessions,
                run.id,
                model_resume,
                ckpt_path,
                resolve_tools=resolve_tools,
                resume=True,
                settings=settings,
            )
            assert completed.state == RunState.COMPLETED
            assert executed_writes == ["proj-9"]

            async with sessions() as db:
                session = await db.get(AgentSession, "s-1")
                assert session is not None
                assert session.committed_checkpoint_id == completed.checkpoint_id
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_tool_error_redacts_and_allows_self_correction_and_clean_branch_after_failure(tmp_path: Path) -> None:
    db_path = tmp_path / "self-correct.db"
    ckpt_path = tmp_path / "checkpoints2.sqlite"
    art_dir = tmp_path / "artifacts2"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(checkpoint_sqlite_path=ckpt_path, secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-2", owner_id=1, agent_id=1, thread_id="t-2", title="demo"))
                run1 = await create_run(
                    db,
                    1,
                    input_text="fetch project",
                    agent_id=1,
                    session_id="s-2",
                    thread_id="t-2",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )

            async def resolve_tools(_db, active_run: AgentRun):
                @tool("fetch_project", description="读取项目详情")
                async def fetch_project(project_id: str) -> str:
                    if project_id == "bad":
                        raise ToolException("参数校验失败: project_id 必须以 p- 开头")
                    return f"project:{project_id}"

                attach_tool_spec(
                    fetch_project,
                    ToolSpec(
                        name="fetch_project",
                        factory=lambda _c: fetch_project,
                        enabled=lambda current: current.id == active_run.id,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                    ),
                )
                return [fetch_project], {}

            model1 = ScriptedChatModel(
                seen_messages=[],
                bound_tool_names=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "c-1", "name": "fetch_project", "args": {"project_id": "bad"}}],
                    ),
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "c-2", "name": "fetch_project", "args": {"project_id": "p-42"}}],
                    ),
                    AIMessage(content="成功获取 p-42"),
                ],
            )
            r1 = await execute_text_run(sessions, run1.id, model1, ckpt_path, resolve_tools=resolve_tools, settings=settings)
            assert r1.state == RunState.COMPLETED
            second_call_msgs = model1.seen_messages[1]
            err_msg = next(m for m in second_call_msgs if isinstance(m, ToolMessage) and m.tool_call_id == "c-1")
            assert "project_id" in str(err_msg.content)

            async with sessions.begin() as db:
                run2 = await create_run(
                    db,
                    1,
                    input_text="broken turn",
                    agent_id=1,
                    session_id="s-2",
                    thread_id="t-2",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
            model_fail = ScriptedChatModel(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[{"id": "c-3", "name": "fetch_project", "args": {"project_id": "p-1"}}],
                    ),
                    AIMessage(content=""),
                ]
            )
            r2 = await execute_text_run(sessions, run2.id, model_fail, ckpt_path, resolve_tools=resolve_tools, settings=settings)
            assert r2.state == RunState.FAILED

            async with sessions.begin() as db:
                run3 = await create_run(
                    db,
                    1,
                    input_text="recover cleanly",
                    agent_id=1,
                    session_id="s-2",
                    thread_id="t-2",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
            model_ok = ScriptedChatModel(responses=[AIMessage(content="恢复正常对话")])
            r3 = await execute_text_run(sessions, run3.id, model_ok, ckpt_path, resolve_tools=resolve_tools, settings=settings)
            assert r3.state == RunState.COMPLETED
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_denied_in_run_matches_call_id_and_compact_arguments_hash(tmp_path: Path) -> None:
    db_path = tmp_path / "denied.db"

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(
                    RunInterrupt(
                        id="int-1",
                        run_id="run-x",
                        owner_id=1,
                        checkpoint_id="ckpt-x",
                        kind=InterruptKind.TOOL_APPROVAL,
                        state=InterruptState.RESOLVED,
                        payload={
                            "actions": [
                                {
                                    "name": "other_tool",
                                    "call_id": "call-denied-1",
                                    "arguments_hash": __import__("hmac")
                                    .new(b"sec", b'{"a":1,"b":"x"}', __import__("hashlib").sha256)
                                    .hexdigest(),
                                }
                            ]
                        },
                        resolution={"decisions": ["reject"]},
                    )
                )
            async with sessions() as db:
                assert await denied_in_run(db, "run-x", "new_tool", "call-denied-1", {"b": "y"}, secret_key="sec") is True
                assert await denied_in_run(db, "run-x", "other_tool", "call-other", {"b": "x", "a": 1}, secret_key="sec") is True
                assert await denied_in_run(db, "run-x", "new_tool", "call-other", {"b": "x", "a": 1}, secret_key="sec") is False
                assert await denied_in_run(db, "run-x", "new_tool", "call-other", {"a": 2}, secret_key="sec") is False
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_parallel_action_tool_calls_overlap_and_preserve_order(tmp_path: Path) -> None:
    import time

    db_path = tmp_path / "parallel-tools.db"
    ckpt_path = tmp_path / "checkpoints-parallel.sqlite"
    art_dir = tmp_path / "artifacts-parallel"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(checkpoint_sqlite_path=ckpt_path, secret_key="test-secret", tool_call_run_limit=3),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-par", owner_id=1, agent_id=1, thread_id="t-par", title="demo"))
                run = await create_run(
                    db,
                    1,
                    input_text="run three queries",
                    agent_id=1,
                    session_id="s-par",
                    thread_id="t-par",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )

            active_now = 0
            max_concurrent = 0
            call_starts: list[float] = []
            call_ends: list[float] = []

            async def resolve_tools(_db, active_run: AgentRun):
                @tool("slow_query", description="并发慢查询")
                async def slow_query(label: str, delay_ms: int) -> str:
                    nonlocal active_now, max_concurrent
                    call_starts.append(time.perf_counter())
                    active_now += 1
                    max_concurrent = max(max_concurrent, active_now)
                    try:
                        await asyncio.sleep(delay_ms / 1000.0)
                        return f"done:{label}"
                    finally:
                        active_now -= 1
                        call_ends.append(time.perf_counter())

                attach_tool_spec(
                    slow_query,
                    ToolSpec(
                        name="slow_query",
                        factory=lambda _c: slow_query,
                        enabled=lambda current: current.id == active_run.id,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                    ),
                )
                return [slow_query], {}

            model = ScriptedChatModel(
                seen_messages=[],
                bound_tool_names=[],
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {"id": "p-1", "name": "slow_query", "args": {"label": "first", "delay_ms": 140}},
                            {"id": "p-2", "name": "slow_query", "args": {"label": "second", "delay_ms": 80}},
                            {"id": "p-3", "name": "slow_query", "args": {"label": "third", "delay_ms": 120}},
                        ],
                    ),
                    AIMessage(content="全部并发完成"),
                ],
            )
            result = await execute_text_run(sessions, run.id, model, ckpt_path, resolve_tools=resolve_tools, settings=settings)
            batch_elapsed_ms = (max(call_ends) - min(call_starts)) * 1000
            assert result.state == RunState.COMPLETED
            assert max_concurrent >= 2
            assert batch_elapsed_ms < 280
            tool_msgs = [m for m in model.seen_messages[1] if isinstance(m, ToolMessage)]
            assert [m.tool_call_id for m in tool_msgs] == ["p-1", "p-2", "p-3"]
            assert [m.content for m in tool_msgs] == ["done:first", "done:second", "done:third"]
        finally:
            await engine.dispose()

    asyncio.run(scenario())
