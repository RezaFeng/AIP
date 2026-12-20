# -*- coding: utf-8 -*-
"""Issue #46 验收测试：任务新建/继续/指定续办纳入会话请求幂等契约、初始事件意图固化、正反冲突零副作用与并发争抢。"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from pathlib import Path
from typing import Any

from pydantic import ValidationError
import pytest
from sqlalchemy import func, select, update

from app.core.custom_exception import CustomException
from app.core.enums.run import RunEventType, RunState, SessionSubmissionReason, TaskIntentKind as CoreTaskIntentKind
from app.models.auth import Admin
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.schemas.agent_session import (
    CanonicalTaskIntent,
    SessionRunCreateIn,
    SessionRunSubmitIn,
    TaskIntentKind,
)
from app.schemas.task_list import TASK_LIFECYCLE_STATUSES, TaskLifecycleStatus
from app.services.runtime.execution import execute_text_run
from app.services.runtime.lifecycle import create_run
from app.services.sessions.execution import create_session_run, matching_retry
from app.services.sessions.service import register_session_plugins
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import v2_test_env


def test_issue46_canonical_task_intent_and_single_enum_statuses() -> None:
    """验收 1：CanonicalTaskIntent 规范化语义等价与互斥校验、TaskIntentKind 枚举分层归位及 TASK_LIFECYCLE_STATUSES 单一枚举派生。"""
    assert TaskIntentKind is CoreTaskIntentKind
    assert TaskIntentKind.__module__ == "app.core.enums.run"

    sub_omitted = SessionRunSubmitIn(input_text="继续处理")
    sub_explicit_false = SessionRunSubmitIn(input_text="继续处理", start_new_task=False)
    sub_start_new = SessionRunSubmitIn(input_text="新建任务", start_new_task=True)
    sub_resume = SessionRunSubmitIn(input_text="续办 A", resume_task_id="  task-A  ")

    assert sub_omitted.canonical_task_intent() == CanonicalTaskIntent(mode=TaskIntentKind.CONTINUE)
    assert sub_explicit_false.canonical_task_intent() == sub_omitted.canonical_task_intent()
    assert sub_start_new.canonical_task_intent() == CanonicalTaskIntent(mode=TaskIntentKind.START_NEW)
    assert sub_resume.canonical_task_intent() == CanonicalTaskIntent(mode=TaskIntentKind.RESUME, resume_task_id="task-A")
    assert sub_resume.resume_task_id == "task-A"

    # start_new_task=True 与 resume_task_id 严禁同时指定
    with pytest.raises(ValidationError):
        SessionRunSubmitIn(input_text="冲突参数", start_new_task=True, resume_task_id="task-A")
    with pytest.raises(ValueError):
        CanonicalTaskIntent.from_submission(start_new_task=True, resume_task_id="task-A")
    with pytest.raises(ValueError):
        CanonicalTaskIntent(mode=TaskIntentKind.CONTINUE, resume_task_id="task-A")

    # 合法任务生命周期状态集合必须由单一 StrEnum 派生
    assert TASK_LIFECYCLE_STATUSES == frozenset(status.value for status in TaskLifecycleStatus)
    assert len(TASK_LIFECYCLE_STATUSES) == len(TaskLifecycleStatus)


async def _seed_two_archived_tasks(env: Any, session_id: str) -> dict[str, Any]:
    """在会话中预置两个可显式恢复的历史任务档案（task-A 与 task-B），初始活动目标为 task-A。"""
    initial_ledger = {
        "version": 2,
        "active_task_id": "task-A",
        "task_id": "task-A",
        "task_status": "active",
        "revision": 2,
        "objective": "任务 A 目标：华东冷链审计",
        "items": [
            {"id": "a1", "title": "收集华东数据", "status": "completed"},
            {"id": "a2", "title": "出具华东审计结论", "status": "in_progress"},
        ],
        "tasks": {
            "task-A": {
                "task_id": "task-A",
                "status": "active",
                "revision": 2,
                "objective": "任务 A 目标：华东冷链审计",
                "items": [
                    {"id": "a1", "title": "收集华东数据", "status": "completed"},
                    {"id": "a2", "title": "出具华东审计结论", "status": "in_progress"},
                ],
            },
            "task-B": {
                "task_id": "task-B",
                "status": "paused",
                "revision": 1,
                "objective": "任务 B 目标：华南仓配复核",
                "items": [
                    {"id": "b1", "title": "拉取华南对账单", "status": "pending"},
                ],
            },
        },
    }
    async with env.sessions.begin() as db:
        sess_obj = await db.get(AgentSession, session_id)
        assert sess_obj is not None
        for tid, rec in initial_ledger["tasks"].items():
            hist_run = await create_run(
                db,
                1,
                session_id=session_id,
                thread_id=sess_obj.thread_id,
                model_id=1,
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=0.2,
                agent_max_output_tokens=1024,
                input_text=f"历史任务 {tid}",
                request_key=f"seed-hist-{tid}",
            )
            hist_run.state = RunState.COMPLETED
            hist_run.active_thread_id = None
            hist_run.task_list = {
                "version": 1,
                "revision": int(rec["revision"]),
                "task_id": tid,
                "task_status": str(rec["status"]),
                "objective": rec["objective"],
                "items": deepcopy(rec["items"]),
            }
        await db.flush()
    return initial_ledger


@pytest.mark.anyio
async def test_issue46_seq1_intent_persistence_and_idempotent_replays_across_lifecycle(tmp_path: Path) -> None:
    """验收 2：提交意图原子固化于 sequence=1 事件；三类相同请求（continue / start_new / resume）
    在运行中、run.task_list 变更后、终态后以及活动目标切换后重放均幂等返回原 Run。
    """
    register_session_plugins()
    async with v2_test_env(tmp_path, db_name="issue46_replay.db", seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("admin")
        sess = (await env.client.post("/api/v2/sessions", json={"title": "幂等重放验收"}, headers=headers)).json()
        session_id = sess["id"]
        await _seed_two_archived_tasks(env, session_id)

        # 1) continue（省略 start_new_task）提交 -> 校验 sequence=1 事件固化 submitted_task_intent
        r_cont = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-continue-1"},
            json={"input_text": "继续推进当前任务"},
        )
        assert r_cont.status_code == 201
        run_cont_id = r_cont.json()["id"]

        async with env.sessions() as db:
            seq1 = await db.scalar(
                select(AgentRunEvent).where(
                    AgentRunEvent.run_id == run_cont_id,
                    AgentRunEvent.sequence == 1,
                )
            )
            assert seq1 is not None
            assert seq1.event_type == RunEventType.STATE
            assert seq1.state == RunState.QUEUED
            assert seq1.details == {"submitted_task_intent": {"mode": "continue"}}

        # 运行前重放（省略与显式 start_new_task=false 等价）
        r_cont_replay1 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-continue-1"},
            json={"input_text": "继续推进当前任务", "start_new_task": False},
        )
        assert r_cont_replay1.status_code == 201
        assert r_cont_replay1.json()["id"] == run_cont_id

        # 模拟运行中 run.task_list 变化并进入终态 COMPLETED
        async with env.sessions.begin() as db:
            run_row = await db.get(AgentRun, run_cont_id)
            assert run_row is not None
            run_row.task_list = {
                "version": 1,
                "revision": 9,
                "task_id": "mutated-during-run",
                "task_status": "completed",
                "items": [{"id": "m1", "title": "已改写步骤", "status": "completed"}],
            }
        fin_cont = await execute_text_run(env.sessions, run_cont_id, ScriptedChatModel([ai_text("继续完成")]))
        assert fin_cont.state == RunState.COMPLETED

        # 2) start_new_task=true 提交并完成
        r_new = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-new-1"},
            json={"input_text": "开启全新任务", "start_new_task": True},
        )
        assert r_new.status_code == 201
        run_new_id = r_new.json()["id"]
        async with env.sessions() as db:
            seq1_new = await db.scalar(
                select(AgentRunEvent).where(AgentRunEvent.run_id == run_new_id, AgentRunEvent.sequence == 1)
            )
            assert seq1_new is not None
            assert seq1_new.details == {"submitted_task_intent": {"mode": "start_new"}}
        fin_new = await execute_text_run(env.sessions, run_new_id, ScriptedChatModel([ai_text("新任务完成")]))
        assert fin_new.state == RunState.COMPLETED

        # 3) resume_task_id="task-B" 提交并完成（切换活动目标到 task-B）
        r_res_b = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-resume-b"},
            json={"input_text": "恢复任务 B", "resume_task_id": "task-B"},
        )
        assert r_res_b.status_code == 201
        run_res_b_id = r_res_b.json()["id"]
        async with env.sessions() as db:
            seq1_res = await db.scalar(
                select(AgentRunEvent).where(AgentRunEvent.run_id == run_res_b_id, AgentRunEvent.sequence == 1)
            )
            assert seq1_res is not None
            assert seq1_res.details == {"submitted_task_intent": {"mode": "resume", "resume_task_id": "task-B"}}
        fin_res_b = await execute_text_run(env.sessions, run_res_b_id, ScriptedChatModel([ai_text("恢复 B 完成")]))
        assert fin_res_b.state == RunState.COMPLETED

        # 再切换活动目标到 task-A，模拟活动目标漂移后再重放全部三类历史幂等键！
        r_switch_a = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-switch-a"},
            json={"input_text": "切回任务 A", "resume_task_id": "task-A"},
        )
        assert r_switch_a.status_code == 201
        await execute_text_run(env.sessions, r_switch_a.json()["id"], ScriptedChatModel([ai_text("切回 A 完成")]))

        # 三类请求在终态 + 活动目标切换后重放仍 100% 幂等返回原 Run
        replay_cont = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-continue-1"},
            json={"input_text": "继续推进当前任务"},
        )
        assert replay_cont.status_code == 201 and replay_cont.json()["id"] == run_cont_id

        replay_new = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-new-1"},
            json={"input_text": "开启全新任务", "start_new_task": True},
        )
        assert replay_new.status_code == 201 and replay_new.json()["id"] == run_new_id

        replay_res_b = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "idem-resume-b"},
            json={"input_text": "恢复任务 B", "resume_task_id": "task-B"},
        )
        assert replay_res_b.status_code == 201 and replay_res_b.json()["id"] == run_res_b_id


@pytest.mark.anyio
async def test_issue46_bidirectional_conflict_pairs_zero_side_effects_and_legacy_compat(tmp_path: Path) -> None:
    """验收 3：三组正反冲突全部返 409 REQUEST_CONFLICT，零新建 Run、零改动 session.task_ledger_json/active_task_id；
    同时验证无 sequence=1 submitted_task_intent 旧记录的保守单向兼容。
    """
    register_session_plugins()
    async with v2_test_env(tmp_path, db_name="issue46_conflicts.db", seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("admin")
        sess = (await env.client.post("/api/v2/sessions", json={"title": "三组正反冲突验收"}, headers=headers)).json()
        session_id = sess["id"]
        await _seed_two_archived_tasks(env, session_id)

        async def _snapshot_state() -> tuple[int, dict[str, Any] | None]:
            async with env.sessions() as db:
                cnt = int(
                    (await db.scalar(select(func.count(AgentRun.id)).where(AgentRun.session_id == session_id))) or 0
                )
                srow = await db.get(AgentSession, session_id)
                assert srow is not None
                return cnt, deepcopy(srow.task_ledger_json)

        async def _assert_conflict(idem_key: str, payload: dict[str, Any]) -> None:
            before_cnt, before_ledger = await _snapshot_state()
            resp = await env.client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**headers, "Idempotency-Key": idem_key},
                json=payload,
            )
            assert resp.status_code == 409
            assert resp.json()["data"]["reason"] == SessionSubmissionReason.REQUEST_CONFLICT
            after_cnt, after_ledger = await _snapshot_state()
            assert after_cnt == before_cnt
            assert after_ledger == before_ledger

        # 组 1 正向：普通 continue -> start_new_task=true 冲突
        r1 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "k-cont"},
            json={"input_text": "同文案请求"},
        )
        assert r1.status_code == 201
        await _assert_conflict("k-cont", {"input_text": "同文案请求", "start_new_task": True})
        # 组 2 反向：普通 continue -> resume_task_id=task-A 冲突
        await _assert_conflict("k-cont", {"input_text": "同文案请求", "resume_task_id": "task-A"})

        # 组 1 反向：start_new_task=true -> 省略 / start_new_task=false 冲突
        r2 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "k-new"},
            json={"input_text": "新开任务文案", "start_new_task": True},
        )
        assert r2.status_code == 201
        await _assert_conflict("k-new", {"input_text": "新开任务文案"})
        await _assert_conflict("k-new", {"input_text": "新开任务文案", "start_new_task": False})
        await _assert_conflict("k-new", {"input_text": "新开任务文案", "resume_task_id": "task-A"})

        # 组 2 正向 + 组 3 正向：resume_task_id=task-A -> 省略 resume_task_id 冲突 & resume_task_id=task-B 冲突
        r3 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "k-res-a"},
            json={"input_text": "恢复文案", "resume_task_id": "task-A"},
        )
        assert r3.status_code == 201
        await _assert_conflict("k-res-a", {"input_text": "恢复文案"})
        await _assert_conflict("k-res-a", {"input_text": "恢复文案", "start_new_task": False})
        await _assert_conflict("k-res-a", {"input_text": "恢复文案", "resume_task_id": "task-B"})

        # 组 3 反向：resume_task_id=task-B -> resume_task_id=task-A 冲突
        r4 = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": "k-res-b"},
            json={"input_text": "恢复文案B", "resume_task_id": "task-B"},
        )
        assert r4.status_code == 201
        await _assert_conflict("k-res-b", {"input_text": "恢复文案B", "resume_task_id": "task-A"})

        # 历史无 submitted_task_intent 旧记录保守单向兼容验证（details=None 与 details 缺少该键均属 MISSING）
        legacy_run_id = r2.json()["id"]
        for legacy_details in (None, {"legacy_meta": "pre-issue46"}):
            async with env.sessions.begin() as db:
                await db.execute(
                    update(AgentRunEvent)
                    .where(AgentRunEvent.run_id == legacy_run_id, AgentRunEvent.sequence == 1)
                    .values(details=legacy_details)
                )
            async with env.sessions() as db:
                matched_legacy_new = await matching_retry(
                    db,
                    1,
                    session_id,
                    SessionRunCreateIn(input_text="新开任务文案", start_new_task=True, request_key="k-new"),
                )
                assert matched_legacy_new is not None and matched_legacy_new.id == legacy_run_id
                with pytest.raises(CustomException) as exc_info:
                    await matching_retry(
                        db,
                        1,
                        session_id,
                        SessionRunCreateIn(input_text="新开任务文案", start_new_task=False, request_key="k-new"),
                    )
                assert exc_info.value.status_code == 409
                assert (exc_info.value.data or {}).get("reason") == SessionSubmissionReason.REQUEST_CONFLICT

        # 损坏的 submitted_task_intent 必须 fail-closed 返 409 REQUEST_CONFLICT，严禁降级到 _matches_legacy_task_intent！
        # 注意 legacy_run_id 的 run.task_list.task_id == f"task-{legacy_run_id}"，若错误降级到旧逻辑会放行 start_new_task=True。
        corrupted_details_cases: list[Any] = [
            {"submitted_task_intent": None},
            {"submitted_task_intent": "start_new"},
            {"submitted_task_intent": ["start_new"]},
            {"submitted_task_intent": {"mode": "garbage"}},
            {"submitted_task_intent": {"mode": "resume"}},
            {"submitted_task_intent": {"mode": "resume", "resume_task_id": "   "}},
            {"submitted_task_intent": {"mode": "resume", "resume_task_id": 123}},
            {"submitted_task_intent": {"mode": "continue", "resume_task_id": "task-A"}},
            {"submitted_task_intent": {"mode": "continue", "resume_task_id": ""}},
            {"submitted_task_intent": {"mode": "start_new", "extra": "unexpected"}},
            ["corrupted-non-dict-details"],
        ]
        for corrupted_details in corrupted_details_cases:
            async with env.sessions.begin() as db:
                await db.execute(
                    update(AgentRunEvent)
                    .where(AgentRunEvent.run_id == legacy_run_id, AgentRunEvent.sequence == 1)
                    .values(details=corrupted_details)
                )
            # 通过完整 HTTP 端点与 matching_retry 双向验证均 fail-closed 返 409，绝不降级放行
            await _assert_conflict("k-new", {"input_text": "新开任务文案", "start_new_task": True})
            await _assert_conflict("k-new", {"input_text": "新开任务文案", "start_new_task": False})


@pytest.mark.anyio
async def test_issue46_concurrent_same_idempotency_key_different_targets_winner_only(tmp_path: Path) -> None:
    """验收 4：并发相同 Idempotency-Key 携带不同任务目标争抢，仅胜者创建 1 条 Run 并更新账本，败者零副作用返 409 REQUEST_CONFLICT。"""
    register_session_plugins()
    async with v2_test_env(tmp_path, db_name="issue46_race.db", seed_default_model=True, seed_default_agent=True) as env:
        headers = env.auth("admin")
        sess = (await env.client.post("/api/v2/sessions", json={"title": "并发争抢零副作用"}, headers=headers)).json()
        session_id = sess["id"]
        await _seed_two_archived_tasks(env, session_id)

        async def _submit_direct(body: SessionRunCreateIn) -> tuple[str, Any]:
            async with env.sessions() as db:
                actor = await db.get(Admin, 1)
                assert actor is not None
                try:
                    run = await create_session_run(session_id, body, actor, db, commit=True)
                    return ("ok", run.id)
                except CustomException as exc:
                    return ("err", (exc.status_code, (exc.data or {}).get("reason")))

        # 并发争抢 1：同 Idempotency-Key，resume_task_id=task-A vs resume_task_id=task-B
        req_a = SessionRunCreateIn(input_text="并发恢复目标", resume_task_id="task-A", request_key="race-key-ab")
        req_b = SessionRunCreateIn(input_text="并发恢复目标", resume_task_id="task-B", request_key="race-key-ab")
        res_a, res_b = await asyncio.gather(_submit_direct(req_a), _submit_direct(req_b))
        outcomes = [res_a, res_b]
        ok_outcomes = [o for o in outcomes if o[0] == "ok"]
        err_outcomes = [o for o in outcomes if o[0] == "err"]
        assert len(ok_outcomes) == 1
        assert len(err_outcomes) == 1
        assert err_outcomes[0][1] == (409, SessionSubmissionReason.REQUEST_CONFLICT)

        winner_id = ok_outcomes[0][1]
        winner_target = "task-A" if res_a[0] == "ok" else "task-B"

        async with env.sessions() as db:
            runs_for_key = list(
                (
                    await db.scalars(
                        select(AgentRun).where(
                            AgentRun.session_id == session_id,
                            AgentRun.request_key == "race-key-ab",
                        )
                    )
                ).all()
            )
            assert len(runs_for_key) == 1
            assert runs_for_key[0].id == winner_id
            assert isinstance(runs_for_key[0].task_list, dict)
            # 败者绝未污染赢家运行的任务标识
            assert runs_for_key[0].task_list.get("task_id") == winner_target

        # 并发争抢 2：同 Idempotency-Key，continue vs start_new_task=true
        req_cont = SessionRunCreateIn(input_text="并发继续与新建", start_new_task=False, request_key="race-key-cn")
        req_new = SessionRunCreateIn(input_text="并发继续与新建", start_new_task=True, request_key="race-key-cn")
        rc1, rc2 = await asyncio.gather(_submit_direct(req_cont), _submit_direct(req_new))
        ok2 = [o for o in (rc1, rc2) if o[0] == "ok"]
        err2 = [o for o in (rc1, rc2) if o[0] == "err"]
        assert len(ok2) == 1
        assert len(err2) == 1
        assert err2[0][1] == (409, SessionSubmissionReason.REQUEST_CONFLICT)

        async with env.sessions() as db:
            runs_cn = list(
                (
                    await db.scalars(
                        select(AgentRun).where(
                            AgentRun.session_id == session_id,
                            AgentRun.request_key == "race-key-cn",
                        )
                    )
                ).all()
            )
            assert len(runs_cn) == 1
            assert runs_cn[0].id == ok2[0][1]
