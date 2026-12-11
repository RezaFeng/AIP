# -*- coding: utf-8 -*-
"""运行与流式域 v2 测试：Run 列表/详情/快照/取消/消息/产物、统一 /spans、/events 游标回放、中断审批恢复与平台运行。"""

from pathlib import Path
from uuid import uuid4

from langchain_core.messages import AIMessage
import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.models.run import AgentRun, RunInterrupt
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run
from tests.support.models import ScriptedChatModel
from tests.support.v2 import TestUserSpec, v2_test_env

_RUNS_USERS = (
    TestUserSpec(id=1, username="r-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="r-user", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_runs_queries_spans_events_cancel_and_platform(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="runs-v2.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        admin_h = env.auth("r-admin")
        user_h = env.auth("r-user")
        sid = (await client.post("/api/v2/sessions", headers=user_h, json={"title": "Run 观测"})).json()["id"]
        run_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "执行一轮文本回复"},
            )
        ).json()["id"]

        run = await execute_text_run(
            sessions,
            run_id,
            ScriptedChatModel(responses=[AIMessage(content="执行完成。")]),
            tmp_path / "checkpoint.db",
        )
        assert run.state == RunState.COMPLETED, f"failure_code={run.failure_code}"

        # Run 列表、详情、快照、消息、产物、子运行、spans、events
        listed = await client.get(f"/api/v2/runs?session_id={sid}&page=1&page_size=10", headers=user_h)
        assert listed.status_code == 200 and listed.json()["total"] == 1

        detail = await client.get(f"/api/v2/runs/{run_id}", headers=user_h)
        assert detail.status_code == 200
        assert detail.json()["state"] == "completed"
        assert "etag" in detail.headers

        snap = await client.get(f"/api/v2/runs/{run_id}/snapshot", headers=user_h)
        assert snap.status_code == 200
        assert snap.json()["run_id"] == run_id
        assert snap.json()["model_id"] == 1

        msgs = await client.get(f"/api/v2/runs/{run_id}/messages", headers=user_h)
        assert msgs.status_code == 200 and len(msgs.json()) == 2

        artifacts = await client.get(f"/api/v2/runs/{run_id}/artifacts", headers=user_h)
        assert artifacts.status_code == 200 and artifacts.json() == []

        children = await client.get(f"/api/v2/runs/{run_id}/children", headers=user_h)
        assert children.status_code == 200 and children.json() == []

        spans = await client.get(f"/api/v2/runs/{run_id}/spans?kind=model&cursor=0&limit=20", headers=user_h)
        assert spans.status_code == 200

        events = await client.get(f"/api/v2/runs/{run_id}/events?cursor=0&limit=50", headers=user_h)
        assert events.status_code == 200
        assert len(events.json()["items"]) >= 1

        # 平台运行（仅管理员可访问）
        assert (await client.get("/api/v2/platform/runs", headers=user_h)).status_code == 403
        plat = await client.get("/api/v2/platform/runs?page=1&page_size=10", headers=admin_h)
        assert plat.status_code == 200
        assert plat.json()["total"] >= 1

        # 取消排队中的 Run
        run2_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "待取消"},
            )
        ).json()["id"]
        cancelled = await client.post(f"/api/v2/runs/{run2_id}/cancel", headers=user_h)
        assert cancelled.status_code == 200
        assert cancelled.json()["state"] == "cancelled"


@pytest.mark.anyio
async def test_user_question_interrupt_list_get_and_resolve(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="runs-v2.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        user_h = env.auth("r-user")
        sid = (await client.post("/api/v2/sessions", headers=user_h, json={"title": "AskUser 中断"})).json()["id"]
        run_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "帮我选择方案"},
            )
        ).json()["id"]

        async with sessions.begin() as db:
            lease = await claim_run(db, run_id)
            assert lease is not None
            interrupt = await persist_interrupt(
                db,
                run_id,
                lease.lease_token,
                "cp-1",
                InterruptKind.USER_QUESTION,
                {"question": "请选择部署环境", "options": [{"label": "生产"}, {"label": "测试"}]},
            )
            interrupt_id = interrupt.id

        # 列出与查看中断
        items = (await client.get(f"/api/v2/runs/{run_id}/interrupts?state=pending", headers=user_h)).json()
        assert len(items) == 1 and items[0]["id"] == interrupt_id

        one = await client.get(f"/api/v2/runs/{run_id}/interrupts/{interrupt_id}", headers=user_h)
        assert one.status_code == 200 and one.json()["kind"] == "user_question"

        # 使用 Discriminated Union (kind="user_question") 回答中断恢复运行
        resolved = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve",
            headers=user_h,
            json={"kind": "user_question", "decision": "answer", "answer": {"selected": ["生产"]}},
        )
        assert resolved.status_code == 200, resolved.text
        assert resolved.json()["state"] == "resolved"

        async with sessions() as db:
            row = await db.get(AgentRun, run_id)
            assert row is not None and row.state == RunState.INTERRUPTED
            persisted = await db.get(RunInterrupt, interrupt_id)
            assert persisted is not None
            assert persisted.state == InterruptState.RESOLVED
            assert persisted.resolution is not None
            assert persisted.resolution.get("answer", {}).get("selected") == ["生产"]
