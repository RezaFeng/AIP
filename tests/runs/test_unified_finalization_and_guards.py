# -*- coding: utf-8 -*-
"""阶段 1D 验收测试：正常执行与故障补偿共享统一完成路径、委派守卫不可跳过且有界重试、4 故障点结果等价与取消胜出竞争。"""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, UserPromptPart
import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactState
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.settings import AppSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt, RunStepSnapshot, RunWorkerHeartbeat
from app.models.session import AgentSession
from app.services.artifacts.store import register_artifact_plugins
from app.services.runtime import execution as runtime_execution
from app.services.runtime import finalization as harness_engine
from app.services.runtime.steps import (
    CursorPhase,
    HarnessState,
    StepCursor,
    save_step_snapshot,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    create_run,
    db_shanghai_now,
    request_cancel,
)
from app.services.runtime.steps import commit_run_step
from app.services.sessions.service import register_session_plugins
from app.services.worker.maintenance import reconcile_and_recover_expired_runs
from app.services.worker.monitor import register_worker
from tests.support.models import ScriptedChatModel
from tests.support.v2 import create_test_sqlite_engine


async def _seed_user_and_session(sessions: async_sessionmaker, *, session_id: str, thread_id: str) -> None:
    async with sessions.begin() as db:
        if await db.get(Admin, 1) is None:
            db.add(Admin(id=1, username="u1", password="x", role=UserRole.ADMIN, status=1))
        db.add(
            AgentSession(
                id=session_id,
                owner_id=1,
                thread_id=thread_id,
                title="stage-1d-session",
            )
        )


@pytest.mark.anyio
async def test_failover_candidate_runs_completion_guard_and_respects_retry_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """0B->1D 反例修复：模型产出候选文本后崩溃，故障转移不得跳过完成守卫；且已消费的纠正预算（1 次）持久化后绝不无限重试。"""
    engine = create_test_sqlite_engine(tmp_path / "stage1d-guard.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    guard_calls = 0

    async def _delegation_guard(_db, _run) -> str | None:
        nonlocal guard_calls
        guard_calls += 1
        if guard_calls == 1:
            return "你尚未委派用户 @ 提及的专家子代理，请先补充委派后再给出最终答复。"
        return None

    monkeypatch.setattr(runtime_execution, "iter_run_completion_guards", lambda: (_delegation_guard,))
    try:
        await _seed_user_and_session(sessions, session_id="sess-guard-1", thread_id="th-guard-1")
        # 场景 A：候选回答尚未过守卫（guard_checked=False, retries=0）-> 崩溃后经维护回队 -> 新 Worker 必须执行守卫并纠偏 1 轮
        async with sessions.begin() as db:
            await register_worker(db, "w-crash-guard", max_concurrency=2)
            run = await create_run(
                db,
                1,
                thread_id="th-guard-1",
                session_id="sess-guard-1",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="@法务 @财务 评审合同",
            )
            claimed = await claim_run(db, run.id, worker_id="w-crash-guard")
            attempt = attempt_from_run(claimed)
            cand_state = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="@法务 @财务 评审合同")]),
                    ModelResponse(parts=[TextPart(content="我直接替他们回答了。")]),
                ],
                completion_guard_retries=0,
                cursor=StepCursor(
                    phase=CursorPhase.CANDIDATE_OUTPUT,
                    completion_guard_retries=0,
                    guard_checked=False,
                ).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=run.thread_id,
                run_id=run.id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=cand_state,
                tenant_id=attempt.tenant_id,
            )
            await commit_run_step(db, attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None, model_calls_delta=1)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-crash-guard").values(last_seen_at=now - timedelta(seconds=120)))

        completed, recovered = await reconcile_and_recover_expired_runs(sessions, stale_seconds=30)
        assert completed == 0 and recovered == 1

        model_after_guard = ScriptedChatModel([ModelResponse(parts=[TextPart(content="已完成法务与财务委派并汇总结论。")])])
        done = await execute_text_run(sessions, run.id, model_after_guard, settings=AppSettings())
        assert done.state == RunState.COMPLETED
        assert guard_calls == 1
        assert len(model_after_guard.seen_messages) == 1
        async with sessions() as db:
            msgs = (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))).all()
            assert len(msgs) == 1
            assert msgs[0].content == "已完成法务与财务委派并汇总结论。"

        # 场景 B：纠正预算已消费（completion_guard_retries=1）后再次崩溃 -> 恢复时不再无限重试，0 次模型调用直接收口
        async def _always_nag(_db, _run) -> str | None:
            return "仍然要求重试"

        monkeypatch.setattr(runtime_execution, "iter_run_completion_guards", lambda: (_always_nag,))
        await _seed_user_and_session(sessions, session_id="sess-guard-2", thread_id="th-guard-2")
        async with sessions.begin() as db:
            await register_worker(db, "w-crash-budget", max_concurrency=2)
            run2 = await create_run(
                db,
                1,
                thread_id="th-guard-2",
                session_id="sess-guard-2",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="第二次",
            )
            claimed2 = await claim_run(db, run2.id, worker_id="w-crash-budget")
            attempt2 = attempt_from_run(claimed2)
            cand_state2 = HarnessState(
                messages=[
                    ModelRequest(parts=[UserPromptPart(content="第二次")]),
                    ModelResponse(parts=[TextPart(content="已纠偏后的最终回答。")]),
                ],
                completion_guard_retries=1,
                cursor=StepCursor(
                    phase=CursorPhase.CANDIDATE_OUTPUT,
                    completion_guard_retries=1,
                    guard_checked=False,
                ).to_dict(),
            )
            snap2 = await save_step_snapshot(
                db,
                thread_id=run2.thread_id,
                run_id=run2.id,
                owner_id=1,
                node_name="model",
                step_index=2,
                state=cand_state2,
                tenant_id=attempt2.tenant_id,
            )
            await commit_run_step(db, attempt2, snapshot_id=snap2.id, expected_prev_checkpoint_id=None, model_calls_delta=2)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == "w-crash-budget").values(last_seen_at=now - timedelta(seconds=120)))

        completed2, recovered2 = await reconcile_and_recover_expired_runs(sessions, stale_seconds=30)
        assert completed2 == 0 and recovered2 == 1

        no_call_model = ScriptedChatModel([])
        done2 = await execute_text_run(sessions, run2.id, no_call_model, settings=AppSettings())
        assert done2.state == RunState.COMPLETED
        assert len(no_call_model.seen_messages) == 0
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_four_fault_points_produce_identical_final_outcome(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """阶段 1D 真实多边界等价测试：真实完成守卫 + 真实 /workspace/output/ 两阶段暂存与原子晋升 + 真实已拒绝审批 + 下游完成钩子观察 READY，
    在正常、守卫前崩溃、交付暂存后崩溃、终态提交后通知前退出 4 种故障点下产出完全等价的最终消息、拒绝说明、交付物与线程指针。
    """
    from dataclasses import replace

    from pydantic_ai.messages import ToolCallPart

    from app.core.enums.tool import RecoveryPolicy, ToolEffect
    from app.core.settings import ArtifactStorageSettings, CodeSandboxSettings
    from app.services.runtime.contracts import register_run_completion_hook, unregister_run_completion_hook
    from app.services.sandbox.lifecycle import SandboxSessionManager
    from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
    from tests.support.models import make_test_tool, resolved_toolset

    register_artifact_plugins()
    register_session_plugins()

    async def _run_scenario(mode: str) -> tuple[str, int, str, int, list[tuple[str, str]], str | None, int, bool]:
        engine = create_test_sqlite_engine(tmp_path / f"stage1d-eq-{mode}.db")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        sandbox_root = tmp_path / f"sandbox-{mode}"
        settings = AppSettings(
            artifact=ArtifactStorageSettings(),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
        )
        manager = SandboxSessionManager(settings=settings)
        guard_seen = 0
        hook_saw_ready = False

        async def _real_guard(_db, target_run) -> str | None:
            nonlocal guard_seen
            guard_seen += 1
            if int(target_run.model_call_count or 0) < 3:
                return "请在报告末尾补充核验声明"
            return None

        async def _downstream_hook(db, completed_run, _completed_at, *, artifact_settings=None) -> None:
            nonlocal hook_saw_ready
            arts = list((await db.scalars(select(Artifact).where(Artifact.run_id == completed_run.id, Artifact.is_deleted == 0))).all())
            hook_saw_ready = bool(arts) and all(a.state == ArtifactState.READY for a in arts)

        hook_name = f"stage1d_observer_{mode}"
        register_run_completion_hook(hook_name, _downstream_hook)
        monkeypatch.setattr(runtime_execution, "iter_run_completion_guards", lambda: (_real_guard,))

        async def _resolve_tools(_db, target_run):
            backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=target_run, settings=settings)
            ws = wrap_run_workspace(backend, readonly=False)
            cap = SandboxWorkspaceCapability(ws, backend=backend)

            async def _write_report() -> str:
                await ws.write_bytes("/workspace/output/report.md", b"# Stage 1D Real Deliverable\n")
                return "wrote /workspace/output/report.md"

            write_tool = make_test_tool(
                "write_report",
                _write_report,
                description="写入报告交付物",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
            )
            return replace(resolved_toolset([write_tool]), capabilities=(cap,))

        try:
            sess_id = f"sess-{mode}"
            thread_id = f"th-{mode}"
            await _seed_user_and_session(sessions, session_id=sess_id, thread_id=thread_id)
            async with sessions.begin() as db:
                run = await create_run(
                    db,
                    1,
                    thread_id=thread_id,
                    session_id=sess_id,
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    input_text="生成报告",
                )
                # 注入一条已拒绝的审批记录，确保正常与补偿路径都统一附加人工拒绝说明
                db.add(
                    RunInterrupt(
                        id=str(uuid4()),
                        run_id=run.id,
                        owner_id=1,
                        checkpoint_id="cp-prior-approval",
                        kind=InterruptKind.TOOL_APPROVAL,
                        payload={"actions": [{"name": "delete_file", "call_id": "c-rej"}]},
                        state=InterruptState.RESOLVED,
                        resolution={"decision": "reject", "decisions": ["reject"]},
                    )
                )

            if mode == "normal":
                model = ScriptedChatModel(
                    [
                        ModelResponse(parts=[ToolCallPart(tool_name="write_report", args={}, tool_call_id="c-wr")]),
                        ModelResponse(parts=[TextPart(content="报告已完成。")]),
                        ModelResponse(parts=[TextPart(content="报告已完成。（已附核验声明）")]),
                    ]
                )
                done = await execute_text_run(sessions, run.id, model, resolve_tools=_resolve_tools, settings=settings)
                assert done.state == RunState.COMPLETED
            elif mode in ("crash_before_guard", "crash_after_deliverable"):
                async with sessions() as db:
                    run_for_ws = await db.get(AgentRun, run.id)
                    assert run_for_ws is not None
                seed_backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run_for_ws, settings=settings)
                seed_ws = wrap_run_workspace(seed_backend, readonly=False)
                await seed_ws.write_bytes("/workspace/output/report.md", b"# Stage 1D Real Deliverable\n")

                is_after_deliv = mode == "crash_after_deliverable"
                async with sessions.begin() as db:
                    await register_worker(db, f"w-{mode}", max_concurrency=2)
                    claimed = await claim_run(db, run.id, worker_id=f"w-{mode}")
                    attempt = attempt_from_run(claimed)
                    cand_state = HarnessState(
                        messages=[
                            ModelRequest(parts=[UserPromptPart(content="生成报告")]),
                            ModelResponse(parts=[TextPart(content="报告已完成。（已附核验声明）" if is_after_deliv else "报告已完成。")]),
                        ],
                        completion_guard_retries=1 if is_after_deliv else 0,
                        cursor=StepCursor(
                            phase=CursorPhase.CANDIDATE_OUTPUT,
                            completion_guard_retries=1 if is_after_deliv else 0,
                            guard_checked=is_after_deliv,
                        ).to_dict(),
                    )
                    snap = await save_step_snapshot(
                        db,
                        thread_id=run.thread_id,
                        run_id=run.id,
                        owner_id=1,
                        node_name="model",
                        step_index=3 if is_after_deliv else 2,
                        state=cand_state,
                        tenant_id=attempt.tenant_id,
                    )
                    await commit_run_step(
                        db,
                        attempt,
                        snapshot_id=snap.id,
                        expected_prev_checkpoint_id=None,
                        model_calls_delta=3 if is_after_deliv else 2,
                        tool_calls_delta=1,
                    )
                    await db.refresh(claimed)
                if is_after_deliv:
                    # 模拟交付物已两阶段暂存（PENDING）后崩溃，尚未进入 complete_run
                    from app.services.tools.builtin.workspace import publish_workspace_output_deliverables

                    staged = await publish_workspace_output_deliverables(
                        sessions,
                        claimed,
                        attempt.token,
                        (SandboxWorkspaceCapability(seed_ws, backend=seed_backend),),
                        settings=settings,
                        publish_ready=False,
                        replace_pending=True,
                        checkpoint_id=snap.id,
                    )
                    assert len(staged) == 1
                async with sessions.begin() as db:
                    now = await db_shanghai_now(db)
                    await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == f"w-{mode}").values(last_seen_at=now - timedelta(seconds=120)))
                c, r = await reconcile_and_recover_expired_runs(sessions, stale_seconds=30)
                assert c == 0 and r == 1
                recovery_model = ScriptedChatModel(
                    [] if is_after_deliv else [ModelResponse(parts=[TextPart(content="报告已完成。（已附核验声明）")])]
                )
                done = await execute_text_run(sessions, run.id, recovery_model, resolve_tools=_resolve_tools, settings=settings)
                assert done.state == RunState.COMPLETED
                assert len(recovery_model.seen_messages) == (0 if is_after_deliv else 1)
            elif mode == "crash_before_notify":
                orig_notify = harness_engine.notify_run_event

                async def _boom_on_terminal(rid: str, *, terminal: bool = False, redis_enabled: bool = False):
                    if terminal:
                        raise RuntimeError("simulated crash before notify")
                    await orig_notify(rid, terminal=terminal, redis_enabled=redis_enabled)

                monkeypatch.setattr(harness_engine, "notify_run_event", _boom_on_terminal)
                try:
                    model = ScriptedChatModel(
                        [
                            ModelResponse(parts=[ToolCallPart(tool_name="write_report", args={}, tool_call_id="c-wr")]),
                            ModelResponse(parts=[TextPart(content="报告已完成。")]),
                            ModelResponse(parts=[TextPart(content="报告已完成。（已附核验声明）")]),
                        ]
                    )
                    done = await execute_text_run(sessions, run.id, model, resolve_tools=_resolve_tools, settings=settings)
                    assert done.state == RunState.COMPLETED
                finally:
                    monkeypatch.setattr(harness_engine, "notify_run_event", orig_notify)

            async with sessions() as db:
                final_run = await db.get(AgentRun, run.id)
                sess = await db.get(AgentSession, sess_id)
                arts = list(
                    (
                        await db.scalars(
                            select(Artifact)
                            .where(Artifact.run_id == run.id, Artifact.is_deleted == 0)
                            .order_by(Artifact.filename.asc())
                        )
                    ).all()
                )
                pub_events = list(
                    (
                        await db.scalars(
                            select(AgentRunEvent).where(
                                AgentRunEvent.run_id == run.id,
                                AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                            )
                        )
                    ).all()
                )
                msgs = (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))).all()
                deliveries = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                        )
                    )
                ).all()
                assert final_run is not None and sess is not None
                assert sess.committed_checkpoint_id == final_run.checkpoint_id
                return (
                    final_run.state,
                    len(msgs),
                    msgs[0].content,
                    len(pub_events),
                    [(a.filename, str(a.state)) for a in arts],
                    "committed_matches" if sess.committed_checkpoint_id == final_run.checkpoint_id else None,
                    len(deliveries),
                    hook_saw_ready,
                )
        finally:
            unregister_run_completion_hook(hook_name)
            await manager.aclose()
            await engine.dispose()

    normal = await _run_scenario("normal")
    before_guard = await _run_scenario("crash_before_guard")
    after_deliverable = await _run_scenario("crash_after_deliverable")
    before_notify = await _run_scenario("crash_before_notify")

    assert normal[0] == RunState.COMPLETED
    assert normal[1] == 1
    assert "1 项操作已拒绝且未执行" in normal[2]
    assert normal[3] == 1
    assert normal[4] == [("report.md", str(ArtifactState.READY))]
    assert normal[5] == "committed_matches"
    assert normal[6] == 1
    assert normal[7] is True
    assert before_guard == normal
    assert after_deliverable == normal
    assert before_notify == normal


@pytest.mark.anyio
async def test_legacy_model_file_pending_superseded_by_canonical_candidate_no_duplicate_ready(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """1-P1-03：跨版本升级场景中若残留旧格式 model-file-* PENDING 交付物，恢复阶段再暂存规范 auto:{ckpt}:* 后仅晋升一份 READY 与一条事件。"""
    from app.core.enums.artifact import ArtifactOrigin, ArtifactVisibility
    from app.services.artifacts.store import build_publication_key, promote_pending_run_artifacts

    engine = create_test_sqlite_engine(tmp_path / "stage1d-legacy-pending.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        await _seed_user_and_session(sessions, session_id="sess-leg", thread_id="th-leg")
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                thread_id="th-leg",
                session_id="sess-leg",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="跨版本恢复",
            )
            run.checkpoint_id = "ckpt-winning-12345"
            run.state = RunState.COMPLETED
            now = await db_shanghai_now(db)
            # 1) 旧格式 model-file-* PENDING
            db.add(
                Artifact(
                    id="art-legacy-pending",
                    owner_id=1,
                    run_id=run.id,
                    filename="report.md",
                    media_type="text/markdown",
                    byte_size=32,
                    sha256="a" * 64,
                    storage_key="runs/legacy/report.md",
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    publication_key=build_publication_key("report.md"),
                    state=ArtifactState.PENDING,
                    is_deleted=0,
                    status=1,
                )
            )
            # 2) 过时候选检查点的 auto:<stale>:* PENDING
            db.add(
                Artifact(
                    id="art-stale-ckpt-pending",
                    owner_id=1,
                    run_id=run.id,
                    filename="stale.md",
                    media_type="text/markdown",
                    byte_size=16,
                    sha256="b" * 64,
                    storage_key="runs/stale/stale.md",
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    publication_key=build_publication_key("stale.md", checkpoint_id="ckpt-old-99999"),
                    state=ArtifactState.PENDING,
                    is_deleted=0,
                    status=1,
                )
            )
            # 3) 规范获胜候选检查点 auto:<winning>:* PENDING（同名 report.md）
            db.add(
                Artifact(
                    id="art-canonical-pending",
                    owner_id=1,
                    run_id=run.id,
                    filename="report.md",
                    media_type="text/markdown",
                    byte_size=32,
                    sha256="a" * 64,
                    storage_key="runs/canonical/report.md",
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    publication_key=build_publication_key("report.md", checkpoint_id=run.checkpoint_id, source_path="/workspace/output/report.md"),
                    state=ArtifactState.PENDING,
                    is_deleted=0,
                    status=1,
                )
            )
            await db.flush()
            await promote_pending_run_artifacts(db, run, now)

        async with sessions() as db:
            ready_arts = list(
                (await db.scalars(select(Artifact).where(Artifact.run_id == run.id, Artifact.state == ArtifactState.READY, Artifact.is_deleted == 0))).all()
            )
            pub_events = list(
                (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                        )
                    )
                ).all()
            )
            legacy_row = await db.get(Artifact, "art-legacy-pending")
            stale_row = await db.get(Artifact, "art-stale-ckpt-pending")
            assert [a.id for a in ready_arts] == ["art-canonical-pending"]
            assert len(pub_events) == 1 and pub_events[0].artifact_id == "art-canonical-pending"
            assert legacy_row is not None and legacy_row.state == ArtifactState.DELETED and legacy_row.is_deleted == 1
            assert stale_row is not None and stale_row.state == ArtifactState.DELETED and stale_row.is_deleted == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_cancel_wins_race_during_finalize_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """finalize_run 在数据库事务外准备交付物期间若收到取消请求，短事务复核必须让取消胜出，禁止再写最终回答或推进会话指针。"""
    register_session_plugins()
    monkeypatch.setattr(runtime_execution, "iter_run_completion_guards", lambda: ())
    engine = create_test_sqlite_engine(tmp_path / "stage1d-cancel-race.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        await _seed_user_and_session(sessions, session_id="sess-cancel", thread_id="th-cancel")
        async with sessions.begin() as db:
            run = await create_run(
                db,
                1,
                thread_id="th-cancel",
                session_id="sess-cancel",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="执行并取消",
            )

        async def _cancel_during_deliverable(sess_maker, target_run, *_args, **_kwargs):
            async with sess_maker.begin() as db:
                await request_cancel(db, target_run.id, 1)
            return []

        monkeypatch.setattr(harness_engine, "publish_workspace_output_deliverables", _cancel_during_deliverable)
        model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="不该成为正式结果")])])
        result = await execute_text_run(sessions, run.id, model, settings=AppSettings())
        assert result.state == RunState.CANCELLED

        async with sessions() as db:
            msgs = (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))).all()
            sess = await db.get(AgentSession, "sess-cancel")
            assert len(msgs) == 0
            assert sess is not None
            if sess.committed_checkpoint_id is not None:
                committed_snap = await db.get(RunStepSnapshot, sess.committed_checkpoint_id)
                assert committed_snap is not None and committed_snap.node_name == "interrupted"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_deliverable_never_ready_when_cancel_wins_and_unrecoverable_workspace_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """调用链 3：取消在 finalize_run 胜出时交付物保持 PENDING 绝不提前公开 READY；工作区不可恢复时失败关闭（runtime_error）。"""
    from app.core.settings import ArtifactStorageSettings, CodeSandboxSettings
    from app.services.sandbox.lifecycle import SandboxSessionManager
    from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
    from app.services.tools.builtin.workspace import UnrecoverableWorkspaceDeliverableError
    from app.services.tools.bindings import ResolvedToolset

    register_artifact_plugins()
    register_session_plugins()
    monkeypatch.setattr(runtime_execution, "iter_run_completion_guards", lambda: ())

    engine = create_test_sqlite_engine(tmp_path / "stage1d-twophase.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    sandbox_root = tmp_path / "sandbox-twophase"
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
    )
    manager = SandboxSessionManager(settings=settings)
    try:
        # 1) 两阶段暂存期间取消胜出 -> Artifact 仍为 PENDING 且 0 条 ARTIFACT_PUBLISHED 事件
        await _seed_user_and_session(sessions, session_id="sess-cancel-art", thread_id="th-cancel-art")
        async with sessions.begin() as db:
            r1 = await create_run(
                db, 1, thread_id="th-cancel-art", session_id="sess-cancel-art",
                agent_system_prompt="", agent_max_output_tokens=None, input_text="生成后被取消",
            )
        async with sessions() as db:
            r1_row = await db.get(AgentRun, r1.id)
            assert r1_row is not None
        b1 = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=r1_row, settings=settings)
        w1 = wrap_run_workspace(b1, readonly=False)
        await w1.write_bytes("/workspace/output/draft.md", b"# Draft not ready\n")

        orig_pub = harness_engine.publish_workspace_output_deliverables

        async def _stage_then_cancel(sess_maker, target_run, lease_tok, caps, **kwargs):
            staged = await orig_pub(sess_maker, target_run, lease_tok, caps, **kwargs)
            async with sess_maker.begin() as db:
                await request_cancel(db, target_run.id, 1)
            return staged

        async def _resolve_ws(_db, target_run):
            backend = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=target_run, settings=settings)
            ws = wrap_run_workspace(backend, readonly=False)
            cap = SandboxWorkspaceCapability(ws, backend=backend)
            backend._acquired = True
            return ResolvedToolset(tools=(), capabilities=(cap,))

        monkeypatch.setattr(harness_engine, "publish_workspace_output_deliverables", _stage_then_cancel)
        try:
            res1 = await execute_text_run(
                sessions,
                r1.id,
                ScriptedChatModel([ModelResponse(parts=[TextPart(content="草稿完成")])]),
                resolve_tools=_resolve_ws,
                settings=settings,
            )
            assert res1.state == RunState.CANCELLED
        finally:
            monkeypatch.setattr(harness_engine, "publish_workspace_output_deliverables", orig_pub)

        async with sessions() as db:
            arts = list((await db.scalars(select(Artifact).where(Artifact.run_id == r1.id))).all())
            assert len(arts) == 1
            assert arts[0].state == ArtifactState.DELETED
            assert arts[0].is_deleted == 1
            pub_evs = list(
                (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == r1.id,
                            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                        )
                    )
                ).all()
            )
            assert pub_evs == []

        # 2) 工作区交付目录不可恢复（抛 UnrecoverableWorkspaceDeliverableError）-> 失败关闭 runtime_error
        await _seed_user_and_session(sessions, session_id="sess-unrec", thread_id="th-unrec")
        async with sessions.begin() as db:
            r2 = await create_run(
                db, 1, thread_id="th-unrec", session_id="sess-unrec",
                agent_system_prompt="", agent_max_output_tokens=None, input_text="临时工作区丢失",
            )

        async def _raise_unrec(*_args, **_kwargs):
            raise UnrecoverableWorkspaceDeliverableError("模拟临时工作区丢失")

        monkeypatch.setattr(harness_engine, "publish_workspace_output_deliverables", _raise_unrec)
        try:
            res2 = await execute_text_run(
                sessions,
                r2.id,
                ScriptedChatModel([ModelResponse(parts=[TextPart(content="已完成输出")])]),
                settings=settings,
            )
            assert res2.state == RunState.FAILED
            assert res2.failure_code == "runtime_error"
        finally:
            monkeypatch.setattr(harness_engine, "publish_workspace_output_deliverables", orig_pub)
    finally:
        await manager.aclose()
        await engine.dispose()
