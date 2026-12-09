# -*- coding: utf-8 -*-
"""验证工作区游标分页索引、O(1) 历史投影预取与读路径续跑状态探测。"""

import app.services.workspace.handoff as workspace_handoff
import asyncio
import contextlib
import os
import re
import sqlite3
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from sqlalchemy import event, inspect
from sqlalchemy.ext.asyncio import create_async_engine
from uuid import uuid4
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.enums.workspace import WorkspaceCoordination, WorkspaceMode
from app.db.session import check_mapped_schema
from app.models.agent import AgentConfig, AgentShare
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch, WorkspaceThread
from app.services.workspace.handoff import workspace_history
from tests.support.ag_ui import environment
from tests.support.paths import REPO_ROOT


# ── test_workspace_pagination ──

"""工作区复合索引与基于键集的游标分页回归测试。"""





def test_workspace_composite_indexes_declared_on_models() -> None:
    """AgentSession 与 WorkspaceThread 元数据包含工作区列表和轮次关联复合索引。"""
    session_indexes = {idx.name: [col.name for col in idx.columns] for idx in AgentSession.__table__.indexes}
    thread_indexes = {idx.name: [col.name for col in idx.columns] for idx in WorkspaceThread.__table__.indexes}
    assert session_indexes.get("ix_yp_agent_session_workspace_thread_turn") == ["workspace_thread_id", "workspace_turn"]
    assert thread_indexes.get("ix_yp_workspace_thread_owner_list") == [
        "owner_id",
        "is_deleted",
        "archived",
        "updated_at",
        "id",
    ]


def test_migration_088_creates_and_drops_composite_indexes(tmp_path: Path) -> None:
    """Alembic 088 迁移能正确建立并回滚工作区复合索引并通过模型一致性检查。"""
    db_path = tmp_path / "alembic_088.db"
    env = os.environ.copy()
    env.update({"DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)})
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    migrate("upgrade", "088")
    with sqlite3.connect(db_path) as conn:
        session_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_agent_session')")}
        thread_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_workspace_thread')")}
    assert "ix_yp_agent_session_workspace_thread_turn" in session_idx
    assert "ix_yp_workspace_thread_owner_list" in thread_idx

    migrate("downgrade", "087")
    with sqlite3.connect(db_path) as conn:
        session_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_agent_session')")}
        thread_idx = {row[1] for row in conn.execute("PRAGMA index_list('yp_workspace_thread')")}
    assert "ix_yp_agent_session_workspace_thread_turn" not in session_idx
    assert "ix_yp_workspace_thread_owner_list" not in thread_idx

    migrate("upgrade", "head")
    migrate("check")

    async def verify_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
        finally:
            await engine.dispose()

    asyncio.run(verify_schema())


def test_list_threads_keyset_pagination_stability_and_validation(tmp_path: Path) -> None:
    """游标分页在翻页期间更新顶部会话时不丢行、不重复，并正确按 id 破平。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            base = shanghai_now(naive=True) - timedelta(hours=2)
            created_ids: list[str] = []
            async with sessions.begin() as db:
                for idx in range(35):
                    tid = f"00000000-0000-0000-0000-{idx:012d}"
                    created_ids.append(tid)
                    ts = base if idx < 5 else base + timedelta(minutes=idx)
                    db.add(
                        WorkspaceThread(
                            id=tid,
                            owner_id=1,
                            title=f"对话 {idx}",
                            title_pending=False,
                            archived=False,
                            is_deleted=0,
                            updated_at=ts,
                        ),
                    )
            first_page = (await client.get("/api/v1/workspace/threads", headers=headers)).json()["data"]
            assert len(first_page["items"]) == 30
            assert first_page["next_cursor"] is not None
            first_ids = [item["id"] for item in first_page["items"]]

            top_id = first_ids[0]
            async with sessions.begin() as db:
                top_thread = await db.get(WorkspaceThread, top_id)
                top_thread.updated_at = shanghai_now(naive=True) + timedelta(minutes=10)

            second_page = (
                await client.get(
                    "/api/v1/workspace/threads",
                    headers=headers,
                    params={"cursor": first_page["next_cursor"]},
                )
            ).json()["data"]
            assert second_page["next_cursor"] is None
            second_ids = [item["id"] for item in second_page["items"]]
            expected_tie_order = [f"00000000-0000-0000-0000-{idx:012d}" for idx in range(4, -1, -1)]
            assert second_ids == expected_tie_order
            assert len(set(first_ids) & set(second_ids)) == 0
            assert set(first_ids) | set(second_ids) == set(created_ids)

            bad = await client.get(
                "/api/v1/workspace/threads",
                headers=headers,
                params={"cursor": "not-a-valid-cursor"},
            )
            assert bad.status_code == 400

            async with sessions() as db:
                def _check_idx(sync_conn):
                    insp = inspect(sync_conn)
                    return {idx["name"] for idx in insp.get_indexes("yp_workspace_thread")}

                conn = await db.connection()
                db_indexes = await conn.run_sync(_check_idx)
                assert "ix_yp_workspace_thread_owner_list" in db_indexes

            small = (
                await client.get(
                    "/api/v1/workspace/threads",
                    headers=headers,
                    params={"limit": 5},
                )
            ).json()["data"]
            assert len(small["items"]) == 5
            assert small["items"][0]["id"] == top_id

    asyncio.run(exercise())


# ── test_workspace_projection ──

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


# ── test_workspace_read_path ──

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
