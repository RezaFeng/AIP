# -*- coding: utf-8 -*-

"""工作区历史投影 O(1) 批量预取、轻量轮询早退与状态一致性回归测试。"""

import asyncio
import contextlib
import re
from uuid import uuid4

from sqlalchemy import event

from app.core.enums.run import RunState
from app.core.enums.workspace import WorkspaceCoordination, WorkspaceMode
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.models.agent_session import AgentSession
from app.models.agent_share import AgentShare
from app.models.workspace_thread import WorkspaceDispatch, WorkspaceThread
from tests.test_ag_ui import environment


@contextlib.contextmanager
def _capture_sql(engine):
    """捕获同步引擎上执行的所有 SQL 语句，用于断言查询次数与列范围。"""
    statements: list[str] = []

    def _before_cursor_execute(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(" ".join(statement.split()))

    event.listen(engine.sync_engine, "before_cursor_execute", _before_cursor_execute)
    try:
        yield statements
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", _before_cursor_execute)


async def _seed_multi_turn_workspace(sessions, *, turn_count: int, runs_per_turn: int) -> tuple[str, list[str]]:
    """构造多轮跨轮引用与协调摘要的工作区数据，用于验证查询复杂度与游标早退。"""
    thread_id = str(uuid4())
    run_ids: list[str] = []
    async with sessions.begin() as db:
        db.add(AgentConfig(id=2, owner_id=2, name="财务助手", default_model_id=1, system_prompt=""))
        db.add(AgentShare(agent_id=2, user_id=1))
        db.add(
            WorkspaceThread(
                id=thread_id,
                owner_id=1,
                title="对账工作区",
                title_pending=False,
                version=turn_count + 1,
            ),
        )
        previous_turn_runs: list[str] = []
        for turn in range(1, turn_count + 1):
            turn_run_ids: list[str] = []
            prev_step_run_id: str | None = None
            for step in range(1, runs_per_turn + 1):
                agent_id = 1 if step % 2 == 1 else 2
                session_id = str(uuid4())
                run_id = str(uuid4())
                db.add(
                    AgentSession(
                        id=session_id,
                        owner_id=1,
                        agent_id=agent_id,
                        workspace_thread_id=thread_id,
                        workspace_turn=turn,
                        thread_id=str(uuid4()),
                        title=f"第 {turn} 轮成员 {step}",
                        model_id=1,
                    ),
                )
                db.add(
                    AgentRun(
                        id=run_id,
                        owner_id=1,
                        agent_id=agent_id,
                        session_id=session_id,
                        thread_id=str(uuid4()),
                        state=RunState.COMPLETED,
                        workspace_step=step,
                        workspace_predecessor_id=prev_step_run_id,
                        workspace_source_ids=list(previous_turn_runs) if previous_turn_runs else None,
                    ),
                )
                prev_step_run_id = run_id
                turn_run_ids.append(run_id)
                run_ids.append(run_id)
            sources = [
                {"run_id": rid, "turn": turn, "agent_id": 1 if idx % 2 == 0 else 2, "name": f"成员{idx}"}
                for idx, rid in enumerate(turn_run_ids)
            ]
            if previous_turn_runs:
                sources.append({"run_id": previous_turn_runs[0], "turn": turn - 1, "agent_id": 1, "name": "前轮"})
            db.add(
                WorkspaceDispatch(
                    thread_id=thread_id,
                    turn=turn,
                    request_id=str(uuid4()),
                    fingerprint=f"fp-{turn}",
                    mode=WorkspaceMode.COLLABORATE,
                    message=f"大任务正文 {turn}：" + ("X" * 2048),
                    coordination=WorkspaceCoordination.COMPLETED,
                    routing={"agent_ids": [1, 2], "missing": []},
                    summary={
                        "answer": f"大摘要正文 {turn}：" + ("Y" * 4096),
                        "sources": sources,
                        "missing": [],
                    },
                ),
            )
            previous_turn_runs = turn_run_ids
    return thread_id, run_ids


def test_unchanged_poll_early_exits_without_heavy_blobs_or_extra_queries(tmp_path):
    """unchanged 轮询在轻量游标命中后直接返回，不读取大 JSON 摘要且总查询数受控。"""

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            engine = sessions.kw["bind"]
            thread_id, _ = await _seed_multi_turn_workspace(sessions, turn_count=3, runs_per_turn=2)
            url = f"/api/v1/workspace/threads/{thread_id}"
            initial = (await client.get(url, headers=headers, params={"limit": 1})).json()["data"]
            cursor = initial["cursor"]
            assert re.fullmatch(r"[0-9a-f]{64}", cursor)

            with _capture_sql(engine) as sqls:
                polled = (await client.get(url, headers=headers, params={"limit": 1, "cursor": cursor})).json()["data"]

            assert polled == {"cursor": cursor, "unchanged": True}
            workspace_sqls = [sql for sql in sqls if "yp_workspace_" in sql or "yp_agent_" in sql]
            assert len(workspace_sqls) <= 7
            assert len(sqls) <= 9
            for sql in sqls:
                select_clause = sql.split(" FROM ", 1)[0]
                assert "yp_workspace_dispatch.routing" not in select_clause
                assert "yp_workspace_dispatch.message" not in select_clause
                assert not re.search(r"yp_workspace_dispatch\.summary(?!\s+IS\s+NOT\s+NULL)", select_clause)

    asyncio.run(exercise())


def test_workspace_snapshot_and_poll_sql_counts_stay_constant_as_runs_grow(tmp_path):
    """完整投影与 unchanged 轮询 SQL 次数均与运行数 N 无关（O(1) 批量预取，无 N+1）。"""

    async def measure(sub_dir, turn_count: int, runs_per_turn: int) -> tuple[int, int]:
        sub_dir.mkdir(parents=True, exist_ok=True)
        async with environment(sub_dir) as (sessions, client, headers):
            engine = sessions.kw["bind"]
            thread_id, _ = await _seed_multi_turn_workspace(sessions, turn_count=turn_count, runs_per_turn=runs_per_turn)
            url = f"/api/v1/workspace/threads/{thread_id}"

            with _capture_sql(engine) as full_sqls:
                full = (await client.get(url, headers=headers)).json()["data"]
            assert len(full["turns"]) == turn_count * runs_per_turn

            page = (await client.get(url, headers=headers, params={"limit": 2})).json()["data"]
            with _capture_sql(engine) as poll_sqls:
                unchanged = (await client.get(url, headers=headers, params={"limit": 2, "cursor": page["cursor"]})).json()["data"]
            assert unchanged == {"cursor": page["cursor"], "unchanged": True}
            return len(full_sqls), len(poll_sqls)

    async def exercise():
        full_small, poll_small = await measure(tmp_path / "small", turn_count=2, runs_per_turn=2)
        full_large, poll_large = await measure(tmp_path / "large", turn_count=6, runs_per_turn=2)
        assert full_small <= 12
        assert full_large <= 12
        assert abs(full_large - full_small) <= 1
        assert poll_small == poll_large <= 9

    asyncio.run(exercise())


def test_lightweight_cursor_invalidates_on_state_followup_revocation_deletion_and_rename(tmp_path):
    """Run 状态流转、补证协调变化、跨轮撤权、旧会话软删与成员改名均可使游标立即失效。"""

    async def exercise():
        async with environment(tmp_path) as (sessions, client, headers):
            thread_id = str(uuid4())
            run_t1 = str(uuid4())
            run_t2 = str(uuid4())
            sess_t1 = str(uuid4())
            sess_t2 = str(uuid4())
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=2, name="财务共享成员", default_model_id=1, system_prompt=""))
                db.add(AgentShare(agent_id=2, user_id=1))
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="演进对话", title_pending=False, version=3))
                db.add(
                    AgentSession(
                        id=sess_t1,
                        owner_id=1,
                        agent_id=2,
                        workspace_thread_id=thread_id,
                        workspace_turn=1,
                        thread_id=str(uuid4()),
                        title="第 1 轮",
                        model_id=1,
                    ),
                )
                db.add(
                    AgentRun(
                        id=run_t1,
                        owner_id=1,
                        agent_id=2,
                        session_id=sess_t1,
                        thread_id=str(uuid4()),
                        state=RunState.COMPLETED,
                    ),
                )
                db.add(
                    AgentSession(
                        id=sess_t2,
                        owner_id=1,
                        agent_id=1,
                        workspace_thread_id=thread_id,
                        workspace_turn=2,
                        thread_id=str(uuid4()),
                        title="第 2 轮",
                        model_id=1,
                    ),
                )
                db.add(
                    AgentRun(
                        id=run_t2,
                        owner_id=1,
                        agent_id=1,
                        session_id=sess_t2,
                        thread_id=str(uuid4()),
                        state=RunState.QUEUED,
                        workspace_source_ids=[run_t1],
                    ),
                )
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp-1",
                        mode=WorkspaceMode.COLLABORATE,
                        message="首轮任务",
                        coordination=WorkspaceCoordination.COMPLETED,
                        routing={},
                        summary={"answer": "第一轮完成", "sources": [{"run_id": run_t1, "turn": 1, "agent_id": 2}], "missing": []},
                    ),
                )
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=2,
                        request_id=str(uuid4()),
                        fingerprint="fp-2",
                        mode=WorkspaceMode.COLLABORATE,
                        message="次轮任务",
                        coordination=WorkspaceCoordination.PENDING,
                        routing={},
                    ),
                )

            url = f"/api/v1/workspace/threads/{thread_id}"

            async def poll_expect_change(prev_cursor: str) -> dict:
                res = (await client.get(url, headers=headers, params={"limit": 1, "cursor": prev_cursor})).json()["data"]
                assert "unchanged" not in res and res["cursor"] != prev_cursor
                return res

            cur = (await client.get(url, headers=headers, params={"limit": 1})).json()["data"]["cursor"]

            async with sessions.begin() as db:
                run = await db.get(AgentRun, run_t2)
                run.state = RunState.COMPLETED
            page = await poll_expect_change(cur)
            assert page["turns"][0]["state"] == RunState.COMPLETED

            async with sessions.begin() as db:
                dispatch = await db.get(WorkspaceDispatch, (thread_id, 2))
                dispatch.coordination = WorkspaceCoordination.COMPLETED
                dispatch.followup = {"requester_run_id": run_t2, "target_agent_id": 2, "state": "dispatched"}
                dispatch.summary = {"answer": "汇总结果", "sources": [{"run_id": run_t2, "turn": 2, "agent_id": 1}], "missing": []}
            page = await poll_expect_change(page["cursor"])
            assert page["coordination"]["2"]["summary"]["answer"] == "汇总结果"

            async with sessions.begin() as db:
                agent1 = await db.get(AgentConfig, 1)
                agent1.name = "改名后的成员"
                agent1.version += 1
            page = await poll_expect_change(page["cursor"])
            assert page["turns"][0]["name"] == "改名后的成员"

            async with sessions.begin() as db:
                from sqlalchemy import delete

                await db.execute(delete(AgentShare).where(AgentShare.agent_id == 2, AgentShare.user_id == 1))
            page = await poll_expect_change(page["cursor"])
            assert page["turns"] == []

            async with sessions.begin() as db:
                s1 = await db.get(AgentSession, sess_t1)
                s1.is_deleted = 1
                s1.version += 1
            await poll_expect_change(page["cursor"])

    asyncio.run(exercise())
