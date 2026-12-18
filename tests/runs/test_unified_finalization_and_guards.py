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

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.settings import AppSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt, RunStepSnapshot, RunWorkerHeartbeat
from app.models.session import AgentSession
from app.services.artifacts.store import register_artifact_plugins
from app.services.harness import engine as harness_engine
from app.services.harness.context import CursorPhase, HarnessState, StepCursor, save_step_snapshot
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import (
    attempt_from_run,
    claim_run,
    commit_run_step,
    create_run,
    db_shanghai_now,
    request_cancel,
)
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

    monkeypatch.setattr(harness_engine, "iter_run_completion_guards", lambda: (_delegation_guard,))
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

        monkeypatch.setattr(harness_engine, "iter_run_completion_guards", lambda: (_always_nag,))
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


@pytest.mark.anyio
async def test_four_fault_points_produce_identical_final_outcome(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """同一任务在正常执行、守卫前崩溃、交付准备后崩溃、终态提交后通知前退出 4 种路径下，最终消息、拒绝说明、交付物与线程指针完全等价。"""
    register_artifact_plugins()
    register_session_plugins()
    monkeypatch.setattr(harness_engine, "iter_run_completion_guards", lambda: ())

    async def _run_scenario(mode: str) -> tuple[str, int, str, ArtifactState, str | None, int]:
        engine = create_test_sqlite_engine(tmp_path / f"stage1d-eq-{mode}.db")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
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
                art_id = str(uuid4())
                db.add(
                    Artifact(
                        id=art_id,
                        owner_id=1,
                        run_id=run.id,
                        source=ArtifactOrigin.GENERATED,
                        state=ArtifactState.PENDING,
                        filename="summary.md",
                        media_type="text/markdown",
                        byte_size=12,
                        sha256="b" * 64,
                        storage_key=f"k-{mode}",
                    )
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
                model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="报告已完成。")])])
                done = await execute_text_run(sessions, run.id, model, settings=AppSettings())
                assert done.state == RunState.COMPLETED
            elif mode in ("crash_before_guard", "crash_after_deliverable"):
                async with sessions.begin() as db:
                    await register_worker(db, f"w-{mode}", max_concurrency=2)
                    claimed = await claim_run(db, run.id, worker_id=f"w-{mode}")
                    attempt = attempt_from_run(claimed)
                    cand_state = HarnessState(
                        messages=[
                            ModelRequest(parts=[UserPromptPart(content="生成报告")]),
                            ModelResponse(parts=[TextPart(content="报告已完成。")]),
                        ],
                        cursor=StepCursor(
                            phase=CursorPhase.CANDIDATE_OUTPUT,
                            guard_checked=(mode == "crash_after_deliverable"),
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
                    await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == f"w-{mode}").values(last_seen_at=now - timedelta(seconds=120)))
                c, r = await reconcile_and_recover_expired_runs(sessions, stale_seconds=30)
                assert c == 0 and r == 1
                no_call_model = ScriptedChatModel([])
                done = await execute_text_run(sessions, run.id, no_call_model, settings=AppSettings())
                assert done.state == RunState.COMPLETED
                assert len(no_call_model.seen_messages) == 0
            elif mode == "crash_before_notify":
                orig_notify = harness_engine.notify_run_event

                async def _boom_on_terminal(rid: str, *, terminal: bool = False, redis_enabled: bool = False):
                    if terminal:
                        raise RuntimeError("simulated crash before notify")
                    await orig_notify(rid, terminal=terminal, redis_enabled=redis_enabled)

                monkeypatch.setattr(harness_engine, "notify_run_event", _boom_on_terminal)
                try:
                    model = ScriptedChatModel([ModelResponse(parts=[TextPart(content="报告已完成。")])])
                    done = await execute_text_run(sessions, run.id, model, settings=AppSettings())
                    assert done.state == RunState.COMPLETED
                finally:
                    monkeypatch.setattr(harness_engine, "notify_run_event", orig_notify)

            async with sessions() as db:
                final_run = await db.get(AgentRun, run.id)
                sess = await db.get(AgentSession, sess_id)
                art = await db.get(Artifact, art_id)
                msgs = (await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.ASSISTANT))).all()
                deliveries = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                        )
                    )
                ).all()
                assert final_run is not None and sess is not None and art is not None
                assert sess.committed_checkpoint_id == final_run.checkpoint_id
                return (
                    final_run.state,
                    len(msgs),
                    msgs[0].content,
                    art.state,
                    "committed_matches" if sess.committed_checkpoint_id == final_run.checkpoint_id else None,
                    len(deliveries),
                )
        finally:
            await engine.dispose()

    normal = await _run_scenario("normal")
    before_guard = await _run_scenario("crash_before_guard")
    after_deliverable = await _run_scenario("crash_after_deliverable")
    before_notify = await _run_scenario("crash_before_notify")

    assert normal[0] == RunState.COMPLETED
    assert normal[1] == 1
    assert "1 项操作已拒绝且未执行" in normal[2]
    assert normal[3] == ArtifactState.READY
    assert normal[4] == "committed_matches"
    assert normal[5] == 1
    assert before_guard == normal
    assert after_deliverable == normal
    assert before_notify == normal


@pytest.mark.anyio
async def test_cancel_wins_race_during_finalize_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """finalize_run 在数据库事务外准备交付物期间若收到取消请求，短事务复核必须让取消胜出，禁止再写最终回答或推进会话指针。"""
    register_session_plugins()
    monkeypatch.setattr(harness_engine, "iter_run_completion_guards", lambda: ())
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
