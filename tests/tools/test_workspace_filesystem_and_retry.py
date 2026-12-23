# -*- coding: utf-8 -*-
"""工作区 FileSystem 自动补齐父目录、零部分副作用边界与可恢复 ModelRetry 语义测试。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, UserPromptPart
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import UserRole
from app.core.enums.run import RunCallFailure, RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.execution import attempt_from_run
from app.core.settings import AppSettings, CodeSandboxSettings
from app.models.run import RunToolAction
from app.models.session import AgentSession
from app.services.auth.approvals import canonicalize_tool_arguments
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import claim_run
from app.services.runtime.contracts import CursorPhase, StepCursor
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import commit_run_step, save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.storage import LocalPosixWorkspaceStorage
from app.services.sandbox.workspace import SandboxWorkspaceBackend
from app.services.tools.bindings import WorkerToolResolver
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.invocation import PlannedToolActionInput, prepare_planned_tool_actions
from app.services.worker.admission import make_single_run_cancel_watcher
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_tool_returns
from tests.support.v2 import TestUserSpec, v2_test_env


def _build_sandbox_settings_and_manager(tmp_path: Path) -> tuple[AppSettings, SandboxSessionManager]:
    settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            enabled=True,
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap_storage"),
            enable_network_deny_policy=True,
        )
    )
    bwrap = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "full"
    manager = SandboxSessionManager(backend=bwrap, settings=settings, owns_backend=False)
    return settings, manager


def _make_ws(manager: SandboxSessionManager, sessions: Any, run: Any, settings: AppSettings) -> SandboxWorkspaceBackend:
    return SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)


def _active_bwrap_ws_dir(manager: SandboxSessionManager) -> Path:
    instances = getattr(manager.backend, "_instances", {})
    assert instances, "expected active bwrap sandbox instance"
    return next(iter(instances.values()))._state.workspace_dir


async def _create_session_run(db: Any, *, input_text: str, session_id: str) -> Any:
    thread_id = f"th-{session_id}"
    db.add(AgentSession(id=session_id, owner_id=1, thread_id=thread_id, title=session_id))
    await db.flush()
    return await create_run(
        db,
        1,
        session_id=session_id,
        thread_id=thread_id,
        input_text=input_text,
        model_id=1,
        agent_system_prompt="",
        agent_max_output_tokens=None,
        workspace_mode=AgentWorkspaceMode.SHARED.value,
    )


@pytest.mark.anyio
async def test_workspace_write_file_auto_creates_missing_parents_in_normal_run(tmp_path: Path) -> None:
    """生产装配下 write_file 写入多级缺失父目录（绝对路径与相对路径）应一次落盘成功，零失败重试。"""
    settings, manager = _build_sandbox_settings_and_manager(tmp_path)
    async with v2_test_env(
        tmp_path,
        db_name="ws-auto-parent-normal.db",
        users=(TestUserSpec(id=1, username="writer", role=UserRole.USER),),
        login_users=False,
        seed_default_model=True,
    ) as env:
        async with env.sessions.begin() as db:
            run = await _create_session_run(
                db,
                input_text="撰写书稿前两章",
                session_id="sess-book-normal",
            )

        resolver = WorkerToolResolver(
            env.sessions,
            sources=(WorkspaceToolSource(),),
            sandbox_manager=manager,
            settings=settings,
        )
        observed_write_desc: list[str] = []
        observed_returns: list[tuple[str, str]] = []

        def on_model(messages, _model_settings, params):
            for t in params.function_tools:
                if t.name == "write_file" and t.description:
                    observed_write_desc.append(t.description)
            returns = extract_tool_returns(messages)
            for part in returns[len(observed_returns) :]:
                observed_returns.append((part.outcome, str(part.content)))
            step = len(returns)
            if step == 0:
                return ai_tool_calls(
                    [
                        {
                            "id": "w-abs",
                            "name": "write_file",
                            "args": {
                                "path": "/workspace/书稿/第1章/1.1_使命定位.md",
                                "content": "# 1.1 使命定位\n云原生数据平台核心定位。",
                            },
                        }
                    ]
                )
            if step == 1:
                return ai_tool_calls(
                    [
                        {
                            "id": "w-rel",
                            "name": "write_file",
                            "args": {
                                "path": "书稿/第2章/小节A/2.1_架构演进.md",
                                "content": "# 2.1 架构演进\n存算分离实践。",
                            },
                        }
                    ]
                )
            return ai_text("两章书稿写入完成")

        result = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolver,
            settings=settings,
            timeout_seconds=15,
            cancel_poll_seconds=0.1,
            cancel_watcher=make_single_run_cancel_watcher,
        )

        assert result.state == RunState.COMPLETED
        assert [outcome for outcome, _ in observed_returns] == ["success", "success"]
        assert "[hash:" in observed_returns[0][1]
        assert "[hash:" in observed_returns[1][1]
        assert all("Han characters" not in content for _, content in observed_returns)
        assert observed_write_desc and "parent" in observed_write_desc[0].lower()

        ws = _make_ws(manager, env.sessions, result, settings)
        assert (await ws.read_bytes("/workspace/书稿/第1章/1.1_使命定位.md")).decode("utf-8") == "# 1.1 使命定位\n云原生数据平台核心定位。"
        assert (await ws.read_bytes("/workspace/书稿/第2章/小节A/2.1_架构演进.md")).decode("utf-8") == "# 2.1 架构演进\n存算分离实践。"

        async with env.sessions() as db:
            actions = list((await db.scalars(select(RunToolAction).where(RunToolAction.run_id == run.id))).all())
        assert len(actions) == 2
        assert all(act.state == ToolActionState.SUCCEEDED.value for act in actions)


@pytest.mark.anyio
async def test_workspace_write_file_auto_creates_missing_parents_in_crash_recovery(tmp_path: Path) -> None:
    """崩溃恢复路径（TOOL_PLANNED 恢复重放）与正常路径共享同一 FileSystem 实现，自动创建缺失父目录并落盘成功。"""
    settings, manager = _build_sandbox_settings_and_manager(tmp_path)
    async with v2_test_env(
        tmp_path,
        db_name="ws-auto-parent-recovery.db",
        users=(TestUserSpec(id=1, username="recover-writer", role=UserRole.USER),),
        login_users=False,
        seed_default_model=True,
    ) as env:
        call_args = {
            "path": "/workspace/恢复书稿/第3章/3.1_湖仓一体.md",
            "content": "# 3.1 湖仓一体\n崩溃恢复后落盘正文。",
        }
        _, args_digest, _ = canonicalize_tool_arguments(call_args)

        async with env.sessions.begin() as db:
            run = await _create_session_run(
                db,
                input_text="恢复写入第3章",
                session_id="sess-book-recovery",
            )
            claimed = await claim_run(db, run.id)
            attempt = attempt_from_run(claimed)
            planned_call = ToolCallPart(tool_name="write_file", args=call_args, tool_call_id="c-rec-write")
            state = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="恢复写入第3章")]),
                    ModelResponse(parts=[planned_call]),
                ],
                cursor=StepCursor(
                    phase=CursorPhase.TOOL_PLANNED,
                    pending_tool_calls=[{"step_seq": 0, "call_id": "c-rec-write", "name": "write_file", "unsafe_write": True}],
                ).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=claimed.thread_id,
                run_id=claimed.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=state,
                tenant_id=int(claimed.tenant_id),
            )
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                committed_step_id=snap.id,
                items=[
                    PlannedToolActionInput(
                        0,
                        "c-rec-write",
                        "write_file",
                        None,
                        args_digest,
                        ToolEffect.WRITE.value,
                        RecoveryPolicy.IDEMPOTENT.value,
                    )
                ],
            )
            actions[0].state = ToolActionState.AUTHORIZED.value
            await commit_run_step(db, attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None)

        resolver = WorkerToolResolver(
            env.sessions,
            sources=(WorkspaceToolSource(),),
            sandbox_manager=manager,
            settings=settings,
        )
        recovered_returns: list[tuple[str, str]] = []

        def on_model(messages, _model_settings, _params):
            returns = extract_tool_returns(messages)
            assert [part.tool_call_id for part in returns] == ["c-rec-write"]
            for part in returns:
                recovered_returns.append((part.outcome, str(part.content)))
            return ai_text("恢复完成")

        result = await execute_text_run(
            env.sessions,
            claimed.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolver,
            claimed_run=claimed,
            settings=settings,
            timeout_seconds=15,
            cancel_poll_seconds=0.1,
            cancel_watcher=make_single_run_cancel_watcher,
        )

        assert result.state == RunState.COMPLETED
        assert len(recovered_returns) == 1 and recovered_returns[0][0] == "success"
        ws = _make_ws(manager, env.sessions, result, settings)
        assert (await ws.read_bytes("/workspace/恢复书稿/第3章/3.1_湖仓一体.md")).decode("utf-8") == "# 3.1 湖仓一体\n崩溃恢复后落盘正文。"

        async with env.sessions() as db:
            acts = list((await db.scalars(select(RunToolAction).where(RunToolAction.run_id == run.id))).all())
        assert [(a.tool_call_id, a.state) for a in acts] == [("c-rec-write", ToolActionState.SUCCEEDED.value)]
        assert "[hash:" in recovered_returns[0][1]


@pytest.mark.anyio
async def test_workspace_write_file_protected_and_colliding_paths_have_zero_partial_side_effects(tmp_path: Path) -> None:
    """写只读/受保护/越界路径（即使父目录位于可写 /workspace 下）不得创建任何残留父目录；父路径为普通文件时返回可重试错误且原文件不受损。"""
    settings, manager = _build_sandbox_settings_and_manager(tmp_path)
    async with v2_test_env(
        tmp_path,
        db_name="ws-zero-partial.db",
        users=(TestUserSpec(id=1, username="guard-user", role=UserRole.USER),),
        login_users=False,
        seed_default_model=True,
    ) as env:
        async with env.sessions.begin() as db:
            run = await _create_session_run(
                db,
                input_text="测试受保护路径与普通文件父路径碰撞",
                session_id="sess-zero-partial",
            )

        ws = _make_ws(manager, env.sessions, run, settings)
        await ws.write_bytes("/workspace/plain.txt", b"keep-me")
        await ws.commit()

        resolver = WorkerToolResolver(
            env.sessions,
            sources=(WorkspaceToolSource(),),
            sandbox_manager=manager,
            settings=settings,
        )
        attempts = [
            ("c-input", "/input/new_input_dir/leak.md"),
            ("c-skills", "/skills/new_skill_dir/leak.md"),
            ("c-harness", "/workspace/ghost_dir/.pydantic-ai-harness/state.json"),
            ("c-outside", "/etc/loom_escape_dir/passwd"),
            ("c-file-parent", "/workspace/plain.txt/sub/child.md"),
        ]
        payloads: list[dict[str, Any]] = []

        def on_model(messages, _model_settings, _params):
            returns = extract_tool_returns(messages)
            if len(returns) > len(payloads):
                payloads.append(json.loads(str(returns[-1].content)))
            idx = len(returns)
            if idx < len(attempts):
                cid, target_path = attempts[idx]
                return ai_tool_calls([{"id": cid, "name": "write_file", "args": {"path": target_path, "content": "x"}}])
            return ai_text("边界检查结束")

        result = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolver,
            settings=settings,
            timeout_seconds=15,
            cancel_poll_seconds=0.1,
            cancel_watcher=make_single_run_cancel_watcher,
        )

        assert result.state == RunState.COMPLETED
        assert len(payloads) == 5
        # 前 4 项均为权限/边界拒绝：分类为 permission_denied 且 retryable=False，零残留目录副作用
        for denied_payload in payloads[:4]:
            assert denied_payload["error"] == RunCallFailure.PERMISSION_DENIED.value
            assert denied_payload["retryable"] is False
        assert not await ws.exists("/workspace/ghost_dir")
        # 第 5 项为普通文件充当父目录：模型可通过调整路径修正，retryable=True，且原文件完好无损
        assert payloads[4]["retryable"] is True
        assert (await ws.read_bytes("/workspace/plain.txt")).decode("utf-8") == "keep-me"


@pytest.mark.anyio
async def test_edit_file_mismatch_returns_retryable_invalid_arguments_and_recovers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """edit_file 片段未命中时保持原文件原子不变，向模型返回 invalid_arguments + retryable=True，并在下一轮纠偏成功。"""
    settings, manager = _build_sandbox_settings_and_manager(tmp_path)
    async with v2_test_env(
        tmp_path,
        db_name="ws-edit-retryable.db",
        users=(TestUserSpec(id=1, username="editor", role=UserRole.USER),),
        login_users=False,
        seed_default_model=True,
    ) as env:
        async with env.sessions.begin() as db:
            run = await _create_session_run(
                db,
                input_text="编辑第1章清单",
                session_id="sess-edit-retry",
            )

        resolver = WorkerToolResolver(
            env.sessions,
            sources=(WorkspaceToolSource(),),
            sandbox_manager=manager,
            settings=settings,
        )
        ws = _make_ws(manager, env.sessions, run, settings)
        initial_text = "# 1.6 清单\n- 条目A：旧描述\n- 条目B：保持不变\n"
        await ws.write_bytes("/workspace/1.6_清单.md", initial_text.encode("utf-8"))
        await ws.commit()
        mismatch_feedback: dict[str, Any] = {}
        writes = []
        original_write = LocalPosixWorkspaceStorage.write_bytes

        async def record_write(storage, path, data, **kwargs):
            written = await original_write(storage, path, data, **kwargs)
            writes.append(path)
            return written

        async def unexpected_copy(*args, **kwargs):
            pytest.fail("工作区文本编辑不应中转到临时文件")

        monkeypatch.setattr(LocalPosixWorkspaceStorage, "write_bytes", record_write)
        monkeypatch.setattr(LocalPosixWorkspaceStorage, "copy_file_to_local", unexpected_copy)

        def on_model(messages, _model_settings, params):
            returns = extract_tool_returns(messages)
            step = len(returns)
            if step == 0:
                schema = next(t.parameters_json_schema for t in params.function_tools if t.name == "edit_file")
                assert set(schema["properties"]) == {"path", "replacements", "expected_hash"}
                assert set(schema["required"]) == {"path", "replacements"}
                assert schema["properties"]["replacements"]["minItems"] == 1
                # 第 2 处 replacement 来自错误文件，模拟真实会话中的串文件替换失败
                return ai_tool_calls(
                    [
                        {
                            "id": "e-bad",
                            "name": "edit_file",
                            "args": {
                                "path": "/workspace/1.6_清单.md",
                                "replacements": [
                                    {"old_text": "- 条目A：旧描述", "new_text": "- 条目A：新描述"},
                                    {"old_text": "- 不存在的跨文件段落", "new_text": "- 误替换"},
                                ],
                            },
                        }
                    ]
                )
            if step == 1:
                # 验证失败时第 1 处替换也未部分落盘（原子性）
                assert (_active_bwrap_ws_dir(manager) / "1.6_清单.md").read_text(encoding="utf-8") == initial_text
                mismatch_feedback.update(json.loads(str(returns[-1].content)))
                return ai_tool_calls(
                    [
                        {
                            "id": "e-good",
                            "name": "edit_file",
                            "args": {
                                "path": "/workspace/1.6_清单.md",
                                "old_text": "- 条目A：旧描述",
                                "new_text": "- 条目A：新描述",
                            },
                        }
                    ]
                )
            if step == 2:
                assert "[hash:" in str(returns[-1].content)
                return ai_tool_calls(
                    [
                        {
                            "id": "stale",
                            "name": "edit_file",
                            "args": {
                                "path": "1.6_清单.md",
                                "expected_hash": "000000000000",
                                "replacements": [{"old_text": "新描述", "new_text": "过期写入"}],
                            },
                        }
                    ]
                )
            if step == 3:
                assert "Conflict:" in str(returns[-1].content)
                return ai_tool_calls(
                    [
                        {
                            "id": "e-batch",
                            "name": "edit_file",
                            "args": {
                                "path": "1.6_清单.md",
                                "replacements": [
                                    {"old_text": "新描述", "new_text": "新描述附录"},
                                    {"old_text": "附录", "new_text": "附录😊甲乙丙"},
                                ],
                            },
                        }
                    ]
                )
            assert len(returns) == 4
            assert "[hash:" in str(returns[-1].content)
            return ai_text("编辑纠偏完成")

        result = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolver,
            settings=settings,
            timeout_seconds=15,
            cancel_poll_seconds=0.1,
            cancel_watcher=make_single_run_cancel_watcher,
        )

        assert result.state == RunState.COMPLETED
        assert writes == ["1.6_清单.md", "1.6_清单.md"]
        assert mismatch_feedback["error"] == RunCallFailure.INVALID_ARGUMENTS.value
        assert mismatch_feedback["retryable"] is True
        assert "replacement 2 not found" in mismatch_feedback["message"]
        assert (await ws.read_bytes("/workspace/1.6_清单.md")).decode("utf-8") == "# 1.6 清单\n- 条目A：新描述附录😊甲乙丙\n- 条目B：保持不变\n"


@pytest.mark.slow
@pytest.mark.anyio
@pytest.mark.parametrize("repair", [True, False])
async def test_delivery_check_on_explicit_and_automatic_publish(tmp_path: Path, repair: bool) -> None:
    from app.models.run import AgentRunMessage
    from app.services.tools.execution import _NativePlanningToolSource

    settings, manager = _build_sandbox_settings_and_manager(tmp_path)
    async with v2_test_env(
        tmp_path, db_name="delivery-check.db", users=(TestUserSpec(id=1, username="writer", role=UserRole.USER),), login_users=False, seed_default_model=True
    ) as env:
        async with env.sessions.begin() as db:
            run = await _create_session_run(db, input_text="生成至少十个汉字的报告", session_id="sess-delivery")
        resolver = WorkerToolResolver(env.sessions, sources=(WorkspaceToolSource(), _NativePlanningToolSource()), sandbox_manager=manager, settings=settings)
        path = "/workspace/output/report.md"
        calls = [
            ("update_task_context", {"delivery_checks": [{"path": path, "metric": "han_characters", "minimum": 10}]}),
            ("write_file", {"path": path, "content": "报告"}),
            ("present_files", {"paths": [path]}),
        ]
        responses = 0

        def on_model(messages, _model_settings, params):
            nonlocal responses
            if calls:
                name, args = calls.pop(0)
                return ai_tool_calls([{"id": name, "name": name, "args": args}])
            responses += 1
            if responses == 1:
                assert "实测 2" in str(extract_tool_returns(messages)[-1].content)
            if repair and responses == 2:
                calls.append(("present_files", {"paths": [path]}))
                return ai_tool_calls([{"id": "correct", "name": "write_file", "args": {"path": path, "content": "这是一份完整的研究报告"}}])
            return ai_text("全部完成")

        result = await execute_text_run(
            env.sessions,
            run.id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolver,
            settings=settings,
            timeout_seconds=20,
            cancel_poll_seconds=0.1,
            cancel_watcher=make_single_run_cancel_watcher,
        )
        assert result.state == RunState.COMPLETED
        assert responses == (3 if repair else 2)
        async with env.sessions() as db:
            answer = await db.scalar(select(AgentRunMessage.content).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == "assistant"))
            if repair:
                assert answer == "全部完成"
            else:
                assert answer and "实测 2" in answer and "全部完成" not in answer
        await manager.aclose()


@pytest.mark.anyio
async def test_docx_checks_reuse_render_only_for_same_digest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import AsyncMock
    from pydantic_ai.workspaces import Workspace
    from app.schemas.task_list import DeliveryCheck
    from app.services.tools.builtin.workspace import DeliveryVerifier

    render = AsyncMock(side_effect=[496, 993])
    monkeypatch.setattr("app.services.sandbox.workspace.render_docx_pages", render)
    verifier = DeliveryVerifier()
    ws = AsyncMock(spec=Workspace)
    check = DeliveryCheck(path="/workspace/book.docx", metric="rendered_pages", minimum=950, maximum=1050)
    await verifier.measure(ws, check.path, tmp_path, (1, "plain"), [], sandbox=True)
    size = DeliveryCheck(path=check.path, metric="bytes", minimum=1)
    await verifier.measure(ws, check.path, tmp_path, (1, "plain"), [size], sandbox=True)
    render.assert_not_awaited()
    for _ in range(2):
        with pytest.raises(ValueError, match="实测 496"):
            await verifier.measure(ws, check.path, tmp_path, (1, "original"), [check], sandbox=True)
    assert render.await_count == 1
    facts = await verifier.measure(ws, check.path, tmp_path, (1, "revised"), [check], sandbox=True)
    assert facts["rendered_pages"] == 993
    assert render.await_count == 2
    snapshot = {"delivery_checks": [check.model_dump()]}
    verifier.results[check.path] = facts
    assert verifier.pending(snapshot) == []
    with pytest.raises(ValueError, match="实测 496"):
        await verifier.measure(ws, check.path, tmp_path, (1, "original"), [check], sandbox=True)
    assert "实测 496" in verifier.pending(snapshot)[0]
    assert render.await_count == 2


def test_delivery_checks_survive_plan_updates_and_retries() -> None:
    from pydantic_ai.exceptions import ModelRetry
    from app.schemas.task_list import prepare_resumed_task_list
    from app.services.tools.builtin.workspace import WorkspaceDeliveryCheck
    from app.services.tools.execution import _patch_ctx

    rule = WorkspaceDeliveryCheck(path="/workspace/report.md", metric="bytes", minimum=10)
    base = _patch_ctx({}, {"delivery_checks": [rule]})
    resumed = prepare_resumed_task_list(base)
    assert resumed is not None
    assert _patch_ctx(resumed, {"delivery_checks": [], "objective": "继续"})["delivery_checks"] == base["delivery_checks"]
    assert _patch_ctx(base, {"delivery_checks": [rule]}) == base
    with pytest.raises(ModelRetry):
        _patch_ctx(base, {"delivery_checks": [rule.model_copy(update={"minimum": 1})]})
