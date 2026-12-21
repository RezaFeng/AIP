# -*- coding: utf-8 -*-
"""孤立 PREPARED 动作自动结算、纯思考空回复一次续跑与 Worker 维护逐条故障隔离回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from pydantic_ai.messages import ModelResponse, TextPart, ThinkingPart, ToolCallPart
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.run import RunModelFailureReason, RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import RunStepSnapshot, RunToolAction
from app.services.runtime.attempts import load_root_budget_tracker, reserve_root_budget_action
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run
import app.services.worker.maintenance as maint_mod
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine, initialize_root_budget


class _StrictArgs(BaseModel):
    count: int


@pytest.mark.anyio
async def test_sdk_rejected_prepared_action_is_settled_without_releasing_other_budget(tmp_path: Path) -> None:
    engine = create_test_sqlite_engine(tmp_path / "prepared-cleanup.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="prep-u", password="x", role=UserRole.ADMIN))
            run = await create_run(db, 1, input_text="参数校验失败后正常完成")
            await initialize_root_budget(db, run.id, max_total_actions=5)
            await reserve_root_budget_action(db, run_id=run.id, action_id="other:inflight", units=1)
            run_id = run.id

        async def _strict_write(count: int) -> str:
            return f"ok:{count}"

        tool = make_test_tool("strict_write", _strict_write, args_model=_StrictArgs, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL)

        async def _resolve(_db: Any, _run: Any) -> Any:
            return resolved_toolset([tool])

        model = ScriptedChatModel(
            responses=[
                ModelResponse(parts=[ToolCallPart(tool_name="strict_write", args='{"count": 1', tool_call_id="bad-json-arg")]),
                ModelResponse(parts=[TextPart(content="参数无效，已说明并结束")]),
            ]
        )
        done = await execute_text_run(sessions, run_id, model, resolve_tools=_resolve)
        assert done.state == RunState.COMPLETED
        async with sessions() as db:
            acts = list((await db.scalars(select(RunToolAction).where(RunToolAction.run_id == run_id))).all())
            assert len(acts) == 1
            assert acts[0].state == ToolActionState.FAILED.value
            assert acts[0].result_ref == {"error": "sdk_rejected_before_dispatch"}
            tracker = await load_root_budget_tracker(db, run_id=run_id)
            assert tracker is not None and tracker.reserved_actions == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_thinking_only_response_retries_once_then_completes_or_fails_empty(tmp_path: Path) -> None:
    engine = create_test_sqlite_engine(tmp_path / "thinking-empty.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="think-u", password="x", role=UserRole.ADMIN))
            run_ok = await create_run(db, 1, input_text="思考后补发正文")
            run_fail = await create_run(db, 1, input_text="连续仅思考")
            ok_id, fail_id = run_ok.id, run_fail.id

        ok_model = ScriptedChatModel(
            responses=[
                ModelResponse(parts=[ThinkingPart(content="先推理一下答案"), TextPart(content="")]),
                ModelResponse(parts=[TextPart(content="最终正文回复")]),
            ]
        )
        done_ok = await execute_text_run(sessions, ok_id, ok_model)
        assert done_ok.state == RunState.COMPLETED
        assert len(ok_model.seen_messages) == 2

        fail_model = ScriptedChatModel(
            responses=[
                ModelResponse(parts=[ThinkingPart(content="仍在思考")]),
                ModelResponse(parts=[ThinkingPart(content="还是没有正文")]),
                ModelResponse(parts=[TextPart(content="不应无限重试")]),
            ]
        )
        done_fail = await execute_text_run(sessions, fail_id, fail_model)
        assert done_fail.state == RunState.FAILED
        assert done_fail.failure_code == RunModelFailureReason.EMPTY
        assert len(fail_model.seen_messages) == 2
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_worker_maintenance_isolates_per_candidate_failures(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_test_sqlite_engine(tmp_path / "maint-iso.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        old_ts: datetime = shanghai_now(naive=True) - timedelta(days=10)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="mt-u", password="x", role=UserRole.ADMIN))
            r_bad = await create_run(db, 1, input_text="bad-orphan")
            r_good = await create_run(db, 1, input_text="good-orphan")
            r_bad.state = RunState.RUNNING  # type: ignore[assignment]
            r_good.state = RunState.RUNNING  # type: ignore[assignment]
            r_bad.worker_id = "dead-w"
            r_good.worker_id = "dead-w"
            r_bad.lease_expires_at = old_ts
            r_good.lease_expires_at = old_ts
            bad_id, good_id = r_bad.id, r_good.id

            t_bad = await create_run(db, 1, input_text="gc-bad")
            t_good = await create_run(db, 1, input_text="gc-good")
            for tr in (t_bad, t_good):
                tr.state = RunState.COMPLETED  # type: ignore[assignment]
                tr.finished_at = old_ts
                db.add_all(
                    [
                        RunStepSnapshot(
                            id=f"{tr.id}-s1", tenant_id=1, owner_id=1, thread_id=tr.thread_id, run_id=tr.id, node_name="model", step_index=1, state_json={}
                        ),
                        RunStepSnapshot(
                            id=f"{tr.id}-s2", tenant_id=1, owner_id=1, thread_id=tr.thread_id, run_id=tr.id, node_name="completed", step_index=2, state_json={}
                        ),
                    ]
                )
                tr.checkpoint_id = f"{tr.id}-s2"
            gc_bad_id, gc_good_id = t_bad.id, t_good.id

        seen_rec: list[str] = []

        async def _flaky_recover(_db: Any, cid: str, **_kw: Any) -> bool:
            seen_rec.append(cid)
            if cid == bad_id:
                raise RuntimeError("poison orphan")
            return True

        monkeypatch.setattr(maint_mod, "recover_orphaned_run", _flaky_recover)
        _, recovered = await maint_mod.reconcile_and_recover_expired_runs(sessions, limit=10, stale_seconds=1)
        assert set(seen_rec) == {bad_id, good_id}
        assert recovered == 1

        orig_scalar = None
        from sqlalchemy.ext.asyncio import AsyncSession

        orig_scalar = AsyncSession.scalar
        tripped = False

        async def _flaky_scalar(self: AsyncSession, statement: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal tripped
            if not tripped and "FOR UPDATE" in str(statement):
                tripped = True
                raise RuntimeError(f"poison gc {gc_bad_id}")
            return await orig_scalar(self, statement, *args, **kwargs)

        monkeypatch.setattr(AsyncSession, "scalar", _flaky_scalar)
        stats = await maint_mod.prune_terminal_step_snapshots(sessions, retention_days=1, limit=10)
        assert stats["runs_scanned"] == 2
        assert stats["runs_processed"] == 1
        assert stats["snapshots_deleted"] == 1
        async with sessions() as db:
            remaining_good = list((await db.scalars(select(RunStepSnapshot.id).where(RunStepSnapshot.run_id == gc_good_id))).all())
            remaining_bad = list((await db.scalars(select(RunStepSnapshot.id).where(RunStepSnapshot.run_id == gc_bad_id))).all())
            assert len(remaining_bad) == 2 or len(remaining_good) == 2
            assert sorted([len(remaining_bad), len(remaining_good)]) == [1, 2]
    finally:
        await engine.dispose()
