# -*- coding: utf-8 -*-

"""工作区读路径默认分页、轻量续跑状态探测与 O(1) 历史/续跑查询回归测试。"""

import asyncio
from uuid import uuid4

from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.models.run import AgentRun
from app.models.run import AgentRunMessage
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch, WorkspaceThread
import app.services.workspace.handoff as workspace_handoff
import app.services.workspace.routing as workspace_routing
from app.services.workspace.handoff import workspace_history
from tests.test_ag_ui import environment
from tests.test_workspace_projection import _capture_sql, _seed_multi_turn_workspace


def test_snapshot_defaults_to_bounded_20_turn_page_when_limit_omitted(tmp_path) -> None:
    """省略 limit 时仍强制返回最多 20 轮并携带分页游标与 next_before。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            thread_id, _ = await _seed_multi_turn_workspace(sessions, turn_count=25, runs_per_turn=1)
            url = f"/api/v1/workspace/threads/{thread_id}"
            body = (await client.get(url, headers=headers)).json()["data"]
            assert len(body["page_turns"]) == 20
            assert body["page_turns"][0] == 25
            assert body["page_turns"][-1] == 6
            assert body["next_before"] == 6
            assert body["cursor"]
            assert len(body["turns"]) == 20

    asyncio.run(exercise())


def test_workspace_history_avoids_n_plus_one_queries(tmp_path) -> None:
    """workspace_history 随轮次数增长时 SQL 查询次数保持常数级，无逐条 N+1 查询。"""

    async def seed_answers(sessions, thread_id: str) -> None:
        async with sessions.begin() as db:
            from sqlalchemy import select

            runs = list(
                await db.scalars(
                    select(AgentRun)
                    .join(AgentSession, AgentSession.id == AgentRun.session_id)
                    .where(AgentSession.workspace_thread_id == thread_id),
                ),
            )
            for run in runs:
                db.add(
                    AgentRunMessage(
                        run_id=run.id,
                        owner_id=1,
                        role=MessageRole.ASSISTANT,
                        content=f"交付 {run.id}",
                    ),
                )

    async def exercise() -> None:
        small_dir = tmp_path / "small"
        small_dir.mkdir(parents=True, exist_ok=True)
        async with environment(small_dir) as (sessions, _client, _headers):
            engine = sessions.kw["bind"]
            thread_id, _ = await _seed_multi_turn_workspace(sessions, turn_count=3, runs_per_turn=2)
            await seed_answers(sessions, thread_id)
            async with sessions() as db:
                with _capture_sql(engine) as small_sqls:
                    small_items = await workspace_history(db, thread_id, owner_id=1, before=4, limit=25)
                assert len(small_items) == 6

        large_dir = tmp_path / "large"
        large_dir.mkdir(parents=True, exist_ok=True)
        async with environment(large_dir) as (sessions, _client, _headers):
            engine = sessions.kw["bind"]
            thread_id, _ = await _seed_multi_turn_workspace(sessions, turn_count=12, runs_per_turn=2)
            await seed_answers(sessions, thread_id)
            async with sessions() as db:
                with _capture_sql(engine) as large_sqls:
                    large_items = await workspace_history(db, thread_id, owner_id=1, before=13, limit=25)
                assert len(large_items) == 24

        assert len(small_sqls) <= 8
        assert len(large_sqls) <= 8
        assert abs(len(large_sqls) - len(small_sqls)) <= 1

    asyncio.run(exercise())


def test_dispatch_continue_uses_lightweight_state_and_single_history_query(tmp_path, monkeypatch) -> None:
    """继续指令走轻量续跑状态探测且 route_turn 至多调用一次 workspace_history。"""
    from langchain_core.messages import AIMessage

    class EmptyRouter:
        async def ainvoke(self, _messages):
            return AIMessage(content='{"assignments":[],"question":""}')

    monkeypatch.setattr(workspace_routing, "build_chat_model", lambda *args, **kwargs: EmptyRouter())

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            thread_id = str(uuid4())
            run_id = str(uuid4())
            session_id = str(uuid4())
            async with sessions.begin() as db:
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="继续测试", title_pending=False, version=2))
                db.add(
                    AgentSession(
                        id=session_id,
                        owner_id=1,
                        agent_id=1,
                        workspace_thread_id=thread_id,
                        workspace_turn=1,
                        thread_id=str(uuid4()),
                        title="第 1 轮",
                        model_id=1,
                    ),
                )
                db.add(
                    AgentRun(
                        id=run_id,
                        owner_id=1,
                        agent_id=1,
                        session_id=session_id,
                        thread_id=str(uuid4()),
                        state=RunState.COMPLETED,
                    ),
                )
                db.add(
                    AgentRunMessage(
                        run_id=run_id,
                        owner_id=1,
                        role=MessageRole.ASSISTANT,
                        content="已完成第一轮分析。",
                    ),
                )

            history_calls = 0
            orig_history = workspace_handoff.workspace_history

            async def counted_history(*args, **kwargs):
                nonlocal history_calls
                history_calls += 1
                return await orig_history(*args, **kwargs)

            monkeypatch.setattr("app.services.workspace.threads.workspace_history", counted_history)

            async def forbid_full_snapshot(*_args, **_kwargs):
                raise AssertionError("继续执行路径不应调用完整 workspace_snapshot")

            monkeypatch.setattr("app.services.workspace.projection.workspace_snapshot", forbid_full_snapshot)

            resp = await client.post(
                f"/api/v1/workspace/threads/{thread_id}/dispatch",
                headers=headers,
                json=dict(mode="auto", expected_version=2, request_id=str(uuid4()), message="继续执行"),
            )
            assert resp.status_code == 201, resp.text
            assert history_calls == 1

    asyncio.run(exercise())


def test_continue_workspace_turn_batches_reused_and_source_checks(tmp_path) -> None:
    """续跑多个已完成和未完成阶段时批量加载与校验历史 Run，SQL 次数不随成员数线性增长。"""

    async def measure(sub_dir, completed_count: int) -> int:
        sub_dir.mkdir(parents=True, exist_ok=True)
        async with environment(sub_dir) as (sessions, client, headers):
            engine = sessions.kw["bind"]
            thread_id = str(uuid4())
            done_runs: list[str] = []
            async with sessions.begin() as db:
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="批量续跑", title_pending=False, version=2))
                for step in range(1, completed_count + 2):
                    sid = str(uuid4())
                    rid = str(uuid4())
                    state = RunState.FAILED if step > completed_count else RunState.COMPLETED
                    db.add(
                        AgentSession(
                            id=sid,
                            owner_id=1,
                            agent_id=1,
                            workspace_thread_id=thread_id,
                            workspace_turn=1,
                            thread_id=str(uuid4()),
                            title=f"步骤 {step}",
                            model_id=1,
                        ),
                    )
                    db.add(
                        AgentRun(
                            id=rid,
                            owner_id=1,
                            agent_id=1,
                            session_id=sid,
                            thread_id=str(uuid4()),
                            state=state,
                        ),
                    )
                    db.add(AgentRunMessage(run_id=rid, owner_id=1, role=MessageRole.USER, content=f"任务 {step}"))
                    if state == RunState.COMPLETED:
                        done_runs.append(rid)
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp-1",
                        mode="collaborate",
                        message="多步骤",
                        routing={"agent_ids": [1], "source_run_ids": done_runs, "reused_run_ids": done_runs},
                    ),
                )

            with _capture_sql(engine) as sqls:
                resp = await client.post(
                    f"/api/v1/workspace/threads/{thread_id}/dispatch",
                    headers=headers,
                    json=dict(mode="auto", expected_version=2, request_id=str(uuid4()), message="继续执行", resume_turn=1),
                )
            assert resp.status_code == 201, resp.text
            return sum(1 for sql in sqls if sql.startswith("SELECT "))

    async def exercise() -> None:
        small_selects = await measure(tmp_path / "small", 2)
        large_selects = await measure(tmp_path / "large", 10)
        assert abs(large_selects - small_selects) <= 2

    asyncio.run(exercise())
