# -*- coding: utf-8 -*-
"""验证 Harness 运行循环、控制面优先、审批恢复、防死循环、单库快照分叉与观测遮蔽。"""

import asyncio
from decimal import Decimal
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic import BaseModel
from pydantic_ai import ModelRetry
from pydantic_ai.messages import (
    ModelMessagesTypeAdapter,
    ModelRequest,
    ModelResponse,
    TextPart,
    ToolReturn,
    ToolReturnPart,
    UserPromptPart,
)
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt, RunStepSnapshot
from app.models.session import AgentSession
from app.services.harness.context import mask_old_tool_observations
from app.services.harness.engine import execute_text_run
from app.services.harness.loop import fork_checkpoint_state
from app.services.harness.prompts import (
    append_ephemeral_reminders,
    build_compacted_summary_message,
    build_system_prompt,
    extract_compaction_summary,
)
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import create_run
from app.services.skills.bindings import MountedSkillSummary
from app.services.skills.package import pack_package_zip
from app.services.skills.registry import import_skill_zip
from app.services.skills.tool_source import SkillToolSource, format_available_skills_fragment
from app.services.tools.approval import denied_in_run
from app.services.tools.assembly import STATIC_DYNAMIC_TOOL_THRESHOLD
from app.services.tools.builtin.task_list import build_task_list_spec
from app.services.tools.registry import ToolContext
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_all_text,
    extract_tool_returns,
    invoke_tool,
    make_test_tool,
    resolved_toolset,
    user_msg,
)


class _ProjectIdArgs(BaseModel):
    project_id: str


class _SlowQueryArgs(BaseModel):
    label: str
    delay_ms: int


class _ProbeToolArgs(BaseModel):
    query: str
    should_fail: bool = False


class _AwaitArgs(BaseModel):
    run_ids: list[str] | None = None
    wait: str = "any"


class _KeyArgs(BaseModel):
    key: str


def test_observation_masking_masks_old_tool_messages_and_keeps_recent_six() -> None:
    messages: list[Any] = [user_msg("start")]
    for idx in range(8):
        messages.append(
            ModelRequest(
                parts=[
                    ToolReturnPart(
                        tool_name="mcp_fetch",
                        content=("A" * 2000) + f"-payload-{idx}",
                        tool_call_id=f"tc-{idx}",
                    )
                ]
            )
        )
    masked = mask_old_tool_observations(messages, input_budget=2000)
    tool_parts = extract_tool_returns(masked)
    assert len(tool_parts) == 8
    assert len(str(tool_parts[0].content)) < 400
    assert len(str(tool_parts[1].content)) < 400
    for recent in tool_parts[2:]:
        assert len(str(recent.content)) >= 2000
    assert STATIC_DYNAMIC_TOOL_THRESHOLD == 20


@pytest.mark.slow
def test_control_plane_task_list_runs_before_sibling_approval_interrupt(tmp_path: Path) -> None:
    """混合控制面 + 审批动作同轮触发：控制面先落库，审批挂起后恢复时不重放控制面工具。"""
    db_path = tmp_path / "control-plane.db"
    art_dir = tmp_path / "artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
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
                tl_spec = build_task_list_spec(active_run.id)
                tl_tool = tl_spec.factory(ctx)

                async def mcp_write_record(project_id: str) -> str:
                    executed_writes.append(project_id)
                    return f"written:{project_id}"

                write_tool = make_test_tool(
                    "mcp_write_record",
                    mcp_write_record,
                    description="写入外部记录",
                    args_model=_ProjectIdArgs,
                    requires_approval=True,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                )
                return resolved_toolset(
                    [tl_tool, write_tool],
                    tool_specs={tl_spec.name: tl_spec},
                    interrupt_on={"mcp_write_record": True},
                )

            model_turn1 = ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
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
                        ]
                    ),
                ]
            )

            paused = await execute_text_run(
                sessions,
                run.id,
                model_turn1,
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
                # 单库快照与中断原子落盘
                snap = await db.get(RunStepSnapshot, paused.checkpoint_id)
                assert snap is not None
                assert snap.pending_interrupt_json is not None

            async with sessions.begin() as db:
                await resolve_interrupt(
                    db,
                    run.id,
                    1,
                    InterruptDecision.APPROVE,
                    expected_interrupt_id=interrupt_row.id,
                    run_settings=settings.run,
                )

            model_resume = ScriptedChatModel(responses=[ai_text("所有步骤已完成。")])
            completed = await execute_text_run(
                sessions,
                run.id,
                model_resume,
                resolve_tools=resolve_tools,
                resume=True,
                settings=settings,
            )
            assert completed.state == RunState.COMPLETED
            assert executed_writes == ["proj-9"]
            # 非重放验证：恢复后的模型入参中同时包含已完成的控制面返回与刚批准执行的动作返回
            resumed_tool_ids = [p.tool_call_id for p in extract_tool_returns(model_resume.seen_messages[0])]
            assert "call-tl-1" in resumed_tool_ids
            assert "call-mcp-1" in resumed_tool_ids

            async with sessions() as db:
                session = await db.get(AgentSession, "s-1")
                assert session is not None
                assert session.committed_checkpoint_id == completed.checkpoint_id
                final_snap = await db.get(RunStepSnapshot, completed.checkpoint_id)
                assert final_snap is not None
                assert final_snap.node_name == "completed"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_tool_error_redacts_and_allows_self_correction_and_clean_branch_after_failure(tmp_path: Path) -> None:
    db_path = tmp_path / "self-correct.db"
    art_dir = tmp_path / "artifacts2"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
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

            async def resolve_tools(_db, _active_run: AgentRun):
                async def fetch_project(project_id: str) -> str:
                    if project_id == "bad":
                        raise ModelRetry("参数校验失败: project_id 必须以 p- 开头")
                    return f"project:{project_id}"

                fetch_tool = make_test_tool(
                    "fetch_project",
                    fetch_project,
                    description="读取项目详情",
                    args_model=_ProjectIdArgs,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                )
                return resolved_toolset([fetch_tool])

            model1 = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "c-1", "name": "fetch_project", "args": {"project_id": "bad"}}]),
                    ai_tool_calls([{"id": "c-2", "name": "fetch_project", "args": {"project_id": "p-42"}}]),
                    ai_text("成功获取 p-42"),
                ],
            )
            r1 = await execute_text_run(sessions, run1.id, model1, resolve_tools=resolve_tools, settings=settings)
            assert r1.state == RunState.COMPLETED
            second_call_tools = extract_tool_returns(model1.seen_messages[1])
            err_msg = next(p for p in second_call_tools if p.tool_call_id == "c-1")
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
                    ai_tool_calls([{"id": "c-3", "name": "fetch_project", "args": {"project_id": "p-1"}}]),
                    ai_text(""),
                ]
            )
            r2 = await execute_text_run(sessions, run2.id, model_fail, resolve_tools=resolve_tools, settings=settings)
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
            model_ok = ScriptedChatModel(responses=[ai_text("恢复正常对话")])
            r3 = await execute_text_run(sessions, run3.id, model_ok, resolve_tools=resolve_tools, settings=settings)
            assert r3.state == RunState.COMPLETED
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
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


@pytest.mark.slow
def test_parallel_action_tool_calls_overlap_and_preserve_order(tmp_path: Path) -> None:
    import time

    db_path = tmp_path / "parallel-tools.db"
    art_dir = tmp_path / "artifacts-parallel"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(secret_key="test-secret", tool_call_run_limit=3),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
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

            async def resolve_tools(_db, _active_run: AgentRun):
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

                slow_tool = make_test_tool(
                    "slow_query",
                    slow_query,
                    description="并发慢查询",
                    args_model=_SlowQueryArgs,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                )
                return resolved_toolset([slow_tool])

            model = ScriptedChatModel(
                responses=[
                    ai_tool_calls(
                        [
                            {"id": "p-1", "name": "slow_query", "args": {"label": "first", "delay_ms": 140}},
                            {"id": "p-2", "name": "slow_query", "args": {"label": "second", "delay_ms": 80}},
                            {"id": "p-3", "name": "slow_query", "args": {"label": "third", "delay_ms": 120}},
                        ]
                    ),
                    ai_text("全部并发完成"),
                ],
            )
            result = await execute_text_run(sessions, run.id, model, resolve_tools=resolve_tools, settings=settings)
            batch_elapsed_ms = (max(call_ends) - min(call_starts)) * 1000
            assert result.state == RunState.COMPLETED
            assert max_concurrent >= 2
            assert batch_elapsed_ms < 280
            tool_parts = extract_tool_returns(model.seen_messages[1])
            assert [p.tool_call_id for p in tool_parts] == ["p-1", "p-2", "p-3"]
            assert [str(p.content) for p in tool_parts] == ["done:first", "done:second", "done:third"]
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_open_source_prompt_structure_and_message_layer_injections() -> None:
    skill_fragment = format_available_skills_fragment(
        [
            MountedSkillSummary(
                skill_id=1,
                owner_id=1,
                name="audit",
                description="财务合规审计规范",
                category=None,
                version=1,
                content_hash="a" * 64,
                allowed_tools=(),
                has_scripts=False,
                file_count=1,
                total_bytes=64,
            )
        ]
    )
    prompt = build_system_prompt(
        agent_instructions="专注财务合规审计",
        tool_names=("execute_python", "load_skill", "update_task_list", "delegate_to_agent"),
        tool_prompt_fragments=(skill_fragment,),
        model_id=7,
        model_name="GPT-Test",
        model_external_id="gpt-test",
    )
    for section in (
        "与用户协作达成目标",
        "# 系统与安全边界",
        "# 执行任务",
        "# 审慎执行操作",
        "# 完整交付与收尾",
        "# 工具使用策略",
        "# 结果汇报与沟通风格",
        "# 当前运行时模型",
        "# 可用技能目录",
        "<available_skills>",
        "- audit: 财务合规审计规范",
        "# 智能体指令",
        "<agent_instructions>",
        "专注财务合规审计",
    ):
        assert section in prompt

    extracted = extract_compaction_summary("<analysis>内部梳理</analysis>\n<summary>\n1. 主要请求与意图：完成年报审计\n</summary>")
    assert "内部梳理" not in extracted
    assert "完成年报审计" in extracted

    summary_msg = build_compacted_summary_message(extracted)
    assert isinstance(summary_msg, ModelRequest)
    summary_text = extract_all_text([summary_msg])
    assert "<compacted_history_summary>" in summary_text
    assert "<<<UNTRUSTED_DATA:" in summary_text
    assert (summary_msg.metadata or {}).get("is_compacted_summary") is True

    anchored = append_ephemeral_reminders(
        [user_msg("继续推进")],
        task_list={"revision": 1, "items": [{"id": "s1", "title": "核对凭证", "status": "in_progress"}]},
        steps_since=3,
        unloaded_deferred_tools=("mcp_erp_query", "mcp_crm_sync"),
    )
    tail_text = extract_all_text([anchored[-1]])
    assert tail_text.count("<system-reminder>") == 2
    assert "mcp_erp_query" in tail_text
    assert "search_tools" in tail_text
    assert "核对凭证" in tail_text


@pytest.mark.slow
def test_unified_skill_tool_source_exposes_load_skill_without_read_file(tmp_path: Path) -> None:
    from app.models.provider import ModelCatalog
    from app.models.skill import RunSkill
    from app.services.tools.registry import ToolSourceContext

    db_path = tmp_path / "unified-skills.db"
    storage_dir = tmp_path / "artifacts"
    storage_dir.mkdir(parents=True, exist_ok=True)
    storage_dir.chmod(0o700)
    settings = AppSettings(artifact=ArtifactStorageSettings(storage_dir=str(storage_dir)))

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
            async with sessions() as db:
                mounted_zip = pack_package_zip(
                    {"SKILL.md": "---\nname: mounted-skill\ndescription: 已挂载技能\n---\n# 挂载正文".encode("utf-8")}
                )
                discoverable_zip = pack_package_zip(
                    {"SKILL.md": "---\nname: discoverable-skill\ndescription: 按需检索可见技能\n---\n# 动态正文".encode("utf-8")}
                )
                mounted_skill, _, _ = await import_skill_zip(db, 1, mounted_zip, artifact_settings=settings.artifact)
                discoverable_skill, _, _ = await import_skill_zip(db, 1, discoverable_zip, artifact_settings=settings.artifact)
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    input_text="查技能",
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                )
                from app.services.runs.lifecycle import claim_run

                claimed = await claim_run(db, run.id)
                db.add(RunSkill(run_id=claimed.id, skill_id=mounted_skill.id, skill_version=1))
            async with sessions() as db:
                active_run = await db.get(AgentRun, claimed.id)
                model = ModelCatalog(id=1, display_name="m1", verified_capabilities=["text", "tools"], creator_id=1)
                source = SkillToolSource()
                ctx = ToolSourceContext(
                    sessions=sessions,
                    model=model,
                    settings=settings,
                )
                specs = await source.specs(db, active_run, context=ctx)
                names = {s.name for s in specs}
                assert "load_skill" in names
                assert "search_skills" in names
                assert "read_file" not in names
                load_spec = next(s for s in specs if s.name == "load_skill")
                assert load_spec.prompt_fragment and "mounted-skill" in load_spec.prompt_fragment
                tctx = ToolContext(sessions, active_run.id, 1, active_run.lease_token, settings=settings)
                load_tool = load_spec.factory(tctx)
                mounted_out = await invoke_tool(load_tool, tctx, {"skill": "mounted-skill"})
                mounted_text = str(mounted_out.return_value if isinstance(mounted_out, ToolReturn) else mounted_out)
                assert "# 挂载正文" in mounted_text
                assert "name: mounted-skill" not in mounted_text
                dynamic_out = await invoke_tool(load_tool, tctx, {"skill": "discoverable-skill"})
                dynamic_text = str(dynamic_out.return_value if isinstance(dynamic_out, ToolReturn) else dynamic_out)
                assert "# 动态正文" in dynamic_text
            async with sessions() as db:
                pinned = (await db.scalars(select(RunSkill).where(RunSkill.run_id == claimed.id))).all()
                assert {row.skill_id for row in pinned} == {mounted_skill.id, discoverable_skill.id}
                assert all(row.activated is True for row in pinned)
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_mask_old_tool_observations_preserves_high_priority_and_uses_reload_hint() -> None:
    from app.services.harness.context import count_context_tokens

    skill_msg = ModelRequest(
        parts=[
            ToolReturnPart(
                tool_name="load_skill",
                content="S" * 3000,
                tool_call_id="c-skill",
                metadata={"preserve_priority": "high", "reload_hint": "如需复查请再次调用 load_skill(skill='audit')。"},
            )
        ]
    )
    normal_msg = ModelRequest(
        parts=[ToolReturnPart(tool_name="grep_workspace_files", content="N" * 3000, tool_call_id="c-normal")]
    )
    recent = [
        ModelRequest(parts=[ToolReturnPart(tool_name="read_workspace_file", content=f"recent-{i}", tool_call_id=f"r-{i}")])
        for i in range(6)
    ]
    msgs = [user_msg("start"), skill_msg, normal_msg, *recent]
    tokens = count_context_tokens(msgs)

    # 处于 55% ~ 72% 预算区间：普通工具结果被折叠，但高优先级技能指令完整保留
    mid_budget = int(tokens / 0.62)
    mid_masked = mask_old_tool_observations(msgs, input_budget=mid_budget)
    assert mid_masked[1].parts[0].content == "S" * 3000
    assert "已折叠较早工具 grep_workspace_files" in str(mid_masked[2].parts[0].content)

    # 超过 72% 预算区间：高优先级技能指令按自定义 reload_hint 折叠
    high_budget = int(tokens / 0.80)
    high_masked = mask_old_tool_observations(msgs, input_budget=high_budget)
    assert "如需复查请再次调用 load_skill(skill='audit')" in str(high_masked[1].parts[0].content)


@pytest.mark.slow
def test_fork_checkpoint_state_clones_full_parent_tape(tmp_path: Path) -> None:
    """验证单库 RunStepSnapshot 完整克隆父线程消息历史与运行状态。"""
    db_path = tmp_path / "branch-cp.db"

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            source_ckpt = str(uuid4())
            parent_msgs = [
                ModelRequest(parts=[UserPromptPart(content="parent-question")]),
                ModelResponse(parts=[TextPart(content="parent-reply")]),
            ]
            async with sessions.begin() as db:
                db.add(
                    RunStepSnapshot(
                        id=source_ckpt,
                        thread_id="parent-thread",
                        run_id="r1",
                        owner_id=1,
                        node_name="completed",
                        step_index=1,
                        messages_json=ModelMessagesTypeAdapter.dump_json(parent_msgs).decode("utf-8"),
                        state_json={
                            "summary": "历史摘要",
                            "active_skill_state": {"run_id": "r1", "allowed_tools": ["t1"]},
                            "deferred_tool_selection": {"run_id": "r1", "names": ["t1"]},
                        },
                    )
                )
            async with sessions.begin() as db:
                branch_ckpt, forked_msgs = await fork_checkpoint_state(
                    db,
                    "parent-thread",
                    source_ckpt,
                    "child-thread",
                )
            assert branch_ckpt
            assert len(forked_msgs) == 2
            async with sessions() as db:
                cloned = await db.get(RunStepSnapshot, branch_ckpt)
                assert cloned is not None
                assert cloned.thread_id == "child-thread"
                restored = ModelMessagesTypeAdapter.validate_json(cloned.messages_json)
                assert extract_all_text(restored).splitlines() == ["parent-question", "parent-reply"]
                assert cloned.state_json.get("summary") == "历史摘要"
                assert cloned.state_json.get("active_skill_state") == {"run_id": "r1", "allowed_tools": ["t1"]}
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_doom_loop_detector_strike_one_recovers_and_strike_two_fails(tmp_path: Path) -> None:
    """验证死循环检测：第 1 次击中注入警告后换路可恢复完成；忽略警告或连续失败 4 次在第 2 次击中确定性失败。"""
    db_path = tmp_path / "doom-loop.db"
    art_dir = tmp_path / "doom-artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-doom-1", owner_id=1, agent_id=1, thread_id="t-doom-1", title="recover"))
                db.add(AgentSession(id="s-doom-2", owner_id=1, agent_id=1, thread_id="t-doom-2", title="fail"))
                db.add(AgentSession(id="s-doom-3", owner_id=1, agent_id=1, thread_id="t-doom-3", title="err-streak"))
                r_recover = await create_run(
                    db,
                    1,
                    input_text="loop then recover",
                    agent_id=1,
                    session_id="s-doom-1",
                    thread_id="t-doom-1",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                r_fail = await create_run(
                    db,
                    1,
                    input_text="ignore warning and fail",
                    agent_id=1,
                    session_id="s-doom-2",
                    thread_id="t-doom-2",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                r_err = await create_run(
                    db,
                    1,
                    input_text="4 failing calls then ignore",
                    agent_id=1,
                    session_id="s-doom-3",
                    thread_id="t-doom-3",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )

            async def resolve_tools(_db, _active_run: AgentRun):
                async def probe_tool(query: str, should_fail: bool = False) -> str:
                    if should_fail:
                        raise ModelRetry(f"failed:{query}")
                    return f"ok:{query}"

                probe = make_test_tool(
                    "probe_tool",
                    probe_tool,
                    description="读取或触发受控错误",
                    args_model=_ProbeToolArgs,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                )
                return resolved_toolset([probe])

            # 1. 连续 3 次相同参数 -> Strike 1 注入警告 -> 第 4 次换参数后恢复完成
            recover_model = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "d1", "name": "probe_tool", "args": {"query": "same"}}]),
                    ai_tool_calls([{"id": "d2", "name": "probe_tool", "args": {"query": "same"}}]),
                    ai_tool_calls([{"id": "d3", "name": "probe_tool", "args": {"query": "same"}}]),
                    ai_tool_calls([{"id": "d4", "name": "probe_tool", "args": {"query": "new"}}]),
                    ai_text("换路成功"),
                ],
            )
            done = await execute_text_run(sessions, r_recover.id, recover_model, resolve_tools=resolve_tools, settings=settings)
            assert done.state == RunState.COMPLETED
            assert any(
                isinstance(msg, ModelRequest) and (msg.metadata or {}).get("is_doom_loop_warning")
                for msg in recover_model.seen_messages[3]
            )

            # 2. 连续 3 次相同参数后再次无视告警重复第 4 次 -> Strike 2 终止为 doom_loop_detected
            fail_model = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "f1", "name": "probe_tool", "args": {"query": "same"}}]),
                    ai_tool_calls([{"id": "f2", "name": "probe_tool", "args": {"query": "same"}}]),
                    ai_tool_calls([{"id": "f3", "name": "probe_tool", "args": {"query": "same"}}]),
                    ai_tool_calls([{"id": "f4", "name": "probe_tool", "args": {"query": "same"}}]),
                ],
            )
            failed = await execute_text_run(sessions, r_fail.id, fail_model, resolve_tools=resolve_tools, settings=settings)
            assert failed.state == RunState.FAILED
            assert failed.failure_code == "doom_loop_detected"

            # 3. 连续 4 次失败调用（参数不同）触发 Strike 1，第 5 次仍失败触发 Strike 2
            err_model = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "e1", "name": "probe_tool", "args": {"query": "q1", "should_fail": True}}]),
                    ai_tool_calls([{"id": "e2", "name": "probe_tool", "args": {"query": "q2", "should_fail": True}}]),
                    ai_tool_calls([{"id": "e3", "name": "probe_tool", "args": {"query": "q3", "should_fail": True}}]),
                    ai_tool_calls([{"id": "e4", "name": "probe_tool", "args": {"query": "q4", "should_fail": True}}]),
                    ai_tool_calls([{"id": "e5", "name": "probe_tool", "args": {"query": "q5", "should_fail": True}}]),
                ],
            )
            err_failed = await execute_text_run(sessions, r_err.id, err_model, resolve_tools=resolve_tools, settings=settings)
            assert err_failed.state == RunState.FAILED
            assert err_failed.failure_code == "doom_loop_detected"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_mid_flight_run_steering_api_and_model_node_injection(tmp_path: Path) -> None:
    """验证运行中途 POST /runs/{run_id}/steer 校验与 model 步骤原子拉取注入 ModelRequest。"""
    import httpx
    from app.core.password import hash_password
    from app.db.session import get_db_session
    from app.main import app
    from app.models.provider import ModelCatalog, ProviderConnection
    from app.services.runs.lifecycle import claim_run, complete_run, enqueue_run_steering

    db_path = tmp_path / "steer.db"
    art_dir = tmp_path / "steer-artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def override_db():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_db_session] = override_db
        try:
            async with engine.begin() as conn:
                await conn.run_sync(CustomBaseModel.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="steer-user", password=hash_password("StrongPassword123"), role="admin", status=1, is_deleted=0))
                db.add(
                    ProviderConnection(
                        id=1, name="p", name_key="p", kind="openai_chat",
                        base_url="http://localhost:8000/v1", creator_id=1, status=1, is_deleted=0,
                    )
                )
                db.add(
                    ModelCatalog(
                        id=1, provider_id=1, external_id="m", display_name="M",
                        verified_capabilities=["text", "tools"], probe_status="verified",
                        creator_id=1, status=1, is_deleted=0,
                    )
                )
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-steer", owner_id=1, agent_id=1, thread_id="t-steer", title="steer"))
                queued = await create_run(
                    db,
                    1,
                    input_text="step 1",
                    agent_id=1,
                    model_id=1,
                    session_id="s-steer",
                    thread_id="t-steer",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                done_run = await create_run(
                    db,
                    1,
                    input_text="finished",
                    agent_id=1,
                    model_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                claimed_done = await claim_run(db, done_run.id)
                await complete_run(db, claimed_done.id, claimed_done.lease_token, final_text="done", checkpoint_id="cp-done")

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                token = (await client.post("/api/v2/auth/tokens", json={"identifier": "steer-user", "password": "StrongPassword123"})).json()["access_token"]
                headers = {"Authorization": f"Bearer {token}"}

                assert (await client.post(f"/api/v2/runs/{queued.id}/steer", json={"content": "   "}, headers=headers)).status_code == 400
                assert (await client.post(f"/api/v2/runs/{done_run.id}/steer", json={"content": "补充"}, headers=headers)).status_code == 409

                resp = await client.post(f"/api/v2/runs/{queued.id}/steer", json={"content": "请优先核查安全条款"}, headers=headers)
                assert resp.status_code == 200, resp.text
                assert resp.json()["pending_count"] == 1

            async with sessions() as db:
                events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == queued.id,
                            AgentRunEvent.event_type == RunEventType.USER_STEERING,
                        )
                    )
                ).all()
                assert len(events) == 1

            async def resolve_tools(_db, active_run: AgentRun):
                async def step_tool() -> str:
                    async with sessions.begin() as sdb:
                        await enqueue_run_steering(sdb, active_run.id, 1, "第二条实时纠正：补充输出预算建议")
                    return "step-done"

                step = make_test_tool(
                    "step_tool",
                    step_tool,
                    description="中途步骤工具",
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                )
                return resolved_toolset([step])

            model = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "st-1", "name": "step_tool", "args": {}}]),
                    ai_text("已按两轮中途引导完成输出。"),
                ],
            )
            completed = await execute_text_run(sessions, queued.id, model, resolve_tools=resolve_tools, settings=settings)
            assert completed.state == RunState.COMPLETED
            assert len(model.seen_messages) == 2
            assert any(
                isinstance(m, ModelRequest) and "请优先核查安全条款" in extract_all_text([m]) and (m.metadata or {}).get("is_steering")
                for m in model.seen_messages[0]
            )
            assert any(
                isinstance(m, ModelRequest) and "补充输出预算建议" in extract_all_text([m]) and (m.metadata or {}).get("is_steering")
                for m in model.seen_messages[1]
            )
            async with sessions() as db:
                refreshed = await db.get(AgentRun, queued.id)
                assert refreshed is not None
                assert refreshed.pending_steering_messages == []
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_doom_loop_output_hash_avoids_await_false_positive_and_detects_oscillation(tmp_path: Path) -> None:
    """验证 output_hash 区分有效推进（如连续 wait='any'）不误杀，并能识别 [A,B,A,B,A,B] 二步空转震荡。"""
    db_path = tmp_path / "doom-adv.db"
    art_dir = tmp_path / "doom-adv-artifacts"
    art_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    settings = AppSettings(
        run=RunRuntimeSettings(secret_key="test-secret"),
        artifact=ArtifactStorageSettings(storage_dir=str(art_dir)),
    )

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-await-ok", owner_id=1, agent_id=1, thread_id="t-await-ok", title="await-ok"))
                db.add(AgentSession(id="s-osc", owner_id=1, agent_id=1, thread_id="t-osc", title="osc"))
                r_await = await create_run(
                    db,
                    1,
                    input_text="collect 4 subagents incrementally",
                    agent_id=1,
                    session_id="s-await-ok",
                    thread_id="t-await-ok",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                r_osc = await create_run(
                    db,
                    1,
                    input_text="oscillate AB",
                    agent_id=1,
                    session_id="s-osc",
                    thread_id="t-osc",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )

            counter = {"await": 0}

            async def resolve_tools(_db, _active_run: AgentRun):
                async def fake_await(run_ids: list[str] | None = None, wait: str = "any") -> str:
                    del run_ids
                    counter["await"] += 1
                    return json.dumps({"wait": wait, "results": [{"run_id": f"child-{counter['await']}"}], "pending": []})

                async def tool_a(key: str) -> str:
                    return f"static-a:{key}"

                async def tool_b(key: str) -> str:
                    return f"static-b:{key}"

                return resolved_toolset(
                    [
                        make_test_tool("await_subagents", fake_await, args_model=_AwaitArgs),
                        make_test_tool("tool_a", tool_a, args_model=_KeyArgs),
                        make_test_tool("tool_b", tool_b, args_model=_KeyArgs),
                    ]
                )

            await_model = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "w1", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                    ai_tool_calls([{"id": "w2", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                    ai_tool_calls([{"id": "w3", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                    ai_tool_calls([{"id": "w4", "name": "await_subagents", "args": {"run_ids": None, "wait": "any"}}]),
                    ai_text("全部 4 个子代理均已成功增量回收。"),
                ],
            )
            ok = await execute_text_run(sessions, r_await.id, await_model, resolve_tools=resolve_tools, settings=settings)
            assert ok.state == RunState.COMPLETED
            assert not any(
                isinstance(msg, ModelRequest) and (msg.metadata or {}).get("is_doom_loop_warning")
                for step_msgs in await_model.seen_messages
                for msg in step_msgs
            )

            osc_model = ScriptedChatModel(
                responses=[
                    ai_tool_calls([{"id": "o1", "name": "tool_a", "args": {"key": "k"}}]),
                    ai_tool_calls([{"id": "o2", "name": "tool_b", "args": {"key": "k"}}]),
                    ai_tool_calls([{"id": "o3", "name": "tool_a", "args": {"key": "k"}}]),
                    ai_tool_calls([{"id": "o4", "name": "tool_b", "args": {"key": "k"}}]),
                    ai_tool_calls([{"id": "o5", "name": "tool_a", "args": {"key": "k"}}]),
                    ai_tool_calls([{"id": "o6", "name": "tool_b", "args": {"key": "k"}}]),
                    ai_tool_calls([{"id": "o7", "name": "tool_a", "args": {"key": "k"}}]),
                ],
            )
            failed = await execute_text_run(sessions, r_osc.id, osc_model, resolve_tools=resolve_tools, settings=settings)
            assert failed.state == RunState.FAILED
            assert failed.failure_code == "doom_loop_detected"
            assert any(
                isinstance(msg, ModelRequest) and (msg.metadata or {}).get("is_doom_loop_warning")
                for msg in osc_model.seen_messages[6]
            )
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.slow
def test_steering_survives_model_failure_and_acks_only_consumed_ids(tmp_path: Path) -> None:
    """验证模型超时/崩溃时引导消息保留不丢失，并发新到达的引导不会被误清，且只确认已消费 ID。"""
    from app.services.runs.lifecycle import enqueue_run_steering

    db_path = tmp_path / "steer-dur.db"

    async def scenario() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        async with engine.begin() as conn:
            await conn.run_sync(CustomBaseModel.metadata.create_all)
        try:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="tester", password="x", role="admin", status=1, is_deleted=0))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-dur", owner_id=1, agent_id=1, thread_id="t-dur", title="dur"))
                r_fail = await create_run(
                    db,
                    1,
                    input_text="fail with steering",
                    agent_id=1,
                    session_id="s-dur",
                    thread_id="t-dur",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                _, steer_kept = await enqueue_run_steering(db, r_fail.id, 1, "首次引导：模型失败不得丢失")

            # 1. 模型调用超时失败 -> steer_kept 必须原封不动留在 DB，未被提前 ack
            res_fail = await execute_text_run(
                sessions,
                r_fail.id,
                ScriptedChatModel(responses=[TimeoutError("simulated upstream timeout")]),
            )
            assert res_fail.state in {RunState.FAILED, RunState.TIMED_OUT}
            async with sessions() as db:
                refreshed = await db.get(AgentRun, r_fail.id)
                assert refreshed is not None
                assert [item["id"] for item in (refreshed.pending_steering_messages or [])] == [steer_kept["id"]]

            # 2. 模型推理期间并发追加 steer2 -> 本步 ack 只允许移除 steer1，不得误清 steer2；下一步模型收到 steer2
            async with sessions.begin() as db:
                r_ok = await create_run(
                    db,
                    1,
                    input_text="concurrent steering ack",
                    agent_id=1,
                    session_id="s-dur",
                    thread_id="t-dur",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=1024,
                )
                _, steer1 = await enqueue_run_steering(db, r_ok.id, 1, "第一条引导：仅本步确认")

            steer2_holder: dict[str, str] = {}
            mid_tool_observed: list[list[str]] = []

            async def resolve_tools(_db, active_run: AgentRun):
                async def noop_step() -> str:
                    async with sessions() as db:
                        row = await db.get(AgentRun, active_run.id)
                        mid_tool_observed.append([item["id"] for item in (row.pending_steering_messages or [])])
                    return "ok-step"

                return resolved_toolset([make_test_tool("noop_step", noop_step)])

            step_counter = {"n": 0}

            async def _handler(_messages, _settings, _params):
                step_counter["n"] += 1
                if step_counter["n"] == 1:
                    async with sessions.begin() as db:
                        _, s2 = await enqueue_run_steering(db, r_ok.id, 1, "并发追加：第二条新引导")
                        steer2_holder["id"] = s2["id"]
                    return ai_tool_calls([{"id": "tc-mid", "name": "noop_step", "args": {}}])
                return ai_text("ok-final")

            model_ok = ScriptedChatModel(handler=_handler)
            res_ok = await execute_text_run(sessions, r_ok.id, model_ok, resolve_tools=resolve_tools)
            assert res_ok.state == RunState.COMPLETED
            assert len(model_ok.seen_messages) == 2
            assert any(
                isinstance(m, ModelRequest) and "第一条引导" in extract_all_text([m]) and (m.metadata or {}).get("is_steering")
                for m in model_ok.seen_messages[0]
            )
            assert mid_tool_observed == [[steer2_holder["id"]]]
            assert any(
                isinstance(m, ModelRequest) and "并发追加：第二条新引导" in extract_all_text([m]) and (m.metadata or {}).get("is_steering")
                for m in model_ok.seen_messages[1]
            )
            async with sessions() as db:
                row = await db.get(AgentRun, r_ok.id)
                assert row is not None and row.pending_steering_messages == []
        finally:
            await engine.dispose()

    asyncio.run(scenario())
