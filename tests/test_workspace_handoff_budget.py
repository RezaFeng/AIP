# -*- coding: utf-8 -*-

"""基于目标模型 Token 预算的统一工作区交接与按需完整交付读取回归测试。"""

import asyncio
import json
from datetime import timedelta
from uuid import uuid4

from sqlalchemy import delete, select

from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.models.agent_run_message import AgentRunMessage
from app.models.agent_session import AgentSession
from app.models.agent_share import AgentShare
from app.models.base import shanghai_now
from app.models.model_catalog import ModelCatalog
from app.services.worker_tools import make_worker_tool_resolver
from app.services.workspace_handoff import workspace_handoff_documents
from tests.test_ag_ui import environment


async def _seed_chain(sessions, *, text_len: int, context_window: int | None) -> tuple[str, str, str, str]:
    """创建包含两步前序与目标运行的顺序协作链，并返回 (target_run_id, step1_id, step2_id, foreign_id)。"""
    thread_id = str(uuid4())
    r1, r2, r3, foreign_run = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    s1, s2, s3, s_foreign = str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4())
    async with sessions.begin() as db:
        model = await db.get(ModelCatalog, 1)
        model.context_window = context_window
        db.add(AgentConfig(id=2, owner_id=2, name="外部分析", default_model_id=1, system_prompt=""))
        db.add(AgentShare(agent_id=2, user_id=1))
        for sid, rid, aid, step, pred, srcs, content in (
            (s1, r1, 1, 1, None, None, "A" * 500 + "\n\n第一句结论。" + ("中间详述内容。" * text_len) + "\n\n最终结论段S1。"),
            (s2, r2, 2, 2, r1, None, "B" * 500 + "\n\n第二句结论。" + ("二步详述内容。" * text_len) + "\n\n最终结论段S2。"),
            (s3, r3, 1, 3, r2, [r1], None),
            (s_foreign, foreign_run, 2, None, None, None, "未授权或无关交付"),
        ):
            db.add(
                AgentSession(
                    id=sid,
                    owner_id=1,
                    agent_id=aid,
                    workspace_thread_id=thread_id if rid != foreign_run else str(uuid4()),
                    workspace_turn=1,
                    thread_id=str(uuid4()),
                    title=f"步骤-{step}",
                    model_id=1,
                ),
            )
            db.add(
                AgentRun(
                    id=rid,
                    owner_id=1,
                    agent_id=aid,
                    session_id=sid,
                    thread_id=str(uuid4()),
                    model_id=1,
                    state=RunState.COMPLETED if content is not None else RunState.RUNNING,
                    workspace_step=step,
                    workspace_predecessor_id=pred,
                    workspace_source_ids=srcs,
                ),
            )
            if content is not None:
                db.add(
                    AgentRunMessage(
                        run_id=rid,
                        owner_id=1,
                        role=MessageRole.ASSISTANT,
                        content=content,
                    ),
                )
    return r3, r1, r2, foreign_run


def test_handoff_budget_scales_with_model_window_and_matches_resume_path(tmp_path) -> None:
    """大窗口模型允许完整内联较长交付，小窗口按优先级折叠并保留头尾；首次与续跑路径逻辑一致。"""

    async def exercise() -> None:
        large_dir = tmp_path / "large"
        large_dir.mkdir(parents=True, exist_ok=True)
        async with environment(large_dir) as (sessions, _client, _headers):
            r3, _r1, _r2, _ = await _seed_chain(sessions, text_len=800, context_window=128000)
            async with sessions() as db:
                run = await db.get(AgentRun, r3)
                docs_first = await workspace_handoff_documents(db, run)
            assert len(docs_first) == 2
            assert all(not doc.truncated for doc in docs_first)
            assert "最终结论段S1" in docs_first[0].content
            assert "最终结论段S2" in docs_first[1].content

        small_dir = tmp_path / "small"
        small_dir.mkdir(parents=True, exist_ok=True)
        async with environment(small_dir) as (sessions, _client, _headers):
            r3, r1, r2, _ = await _seed_chain(sessions, text_len=800, context_window=8192)
            async with sessions() as db:
                run = await db.get(AgentRun, r3)
                docs_first = await workspace_handoff_documents(db, run)
            assert len(docs_first) == 2
            assert any(doc.truncated for doc in docs_first)
            assert docs_first[1].content.endswith("最终结论段S2。")
            assert "read_workspace_delivery" in docs_first[0].content or "read_workspace_delivery" in docs_first[1].content

            async with sessions.begin() as db:
                resumed = await db.get(AgentRun, r3)
                resumed.workspace_predecessor_id = None
                resumed.workspace_source_ids = [r1, r2]
                await db.flush()
                docs_resumed = await workspace_handoff_documents(db, resumed)
            assert [doc.content for doc in docs_resumed] == [doc.content for doc in docs_first]
            assert [doc.truncated for doc in docs_resumed] == [doc.truncated for doc in docs_first]

    asyncio.run(exercise())


def test_read_workspace_delivery_tool_paginates_and_enforces_scope_and_acl(tmp_path) -> None:
    """内置 read_workspace_delivery 支持按偏移分页读取完整交付并拒绝未授权或越界 run_id。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _client, _headers):
            r3, r1, _r2, foreign_run = await _seed_chain(sessions, text_len=600, context_window=8192)
            async with sessions.begin() as db:
                run = await db.get(AgentRun, r3)
                run.lease_token = "lease-r3"
                run.lease_expires_at = shanghai_now(naive=True) + timedelta(minutes=5)
                expected_full = await db.scalar(
                    select(AgentRunMessage.content).where(AgentRunMessage.run_id == r1, AgentRunMessage.role == MessageRole.ASSISTANT),
                )

            resolver = make_worker_tool_resolver(sessions)
            async with sessions() as db:
                run = await db.get(AgentRun, r3)
                tools, _ = await resolver(db, run)
            by_name = {tool.name: tool for tool in tools}
            assert "read_workspace_delivery" in by_name
            reader = by_name["read_workspace_delivery"]

            first_chunk = json.loads(await reader.ainvoke({"run_id": r1, "offset": 0, "limit": 2000}))
            assert first_chunk["run_id"] == r1
            assert first_chunk["has_more"] is True
            assert first_chunk["next_offset"] == 2000
            second_chunk = json.loads(await reader.ainvoke({"run_id": r1, "offset": first_chunk["next_offset"], "limit": 8000}))
            assert second_chunk["has_more"] is False
            assert first_chunk["content"] + second_chunk["content"] == expected_full

            out_of_scope = await reader.ainvoke({"run_id": foreign_run, "offset": 0, "limit": 100})
            assert "不可读取" in out_of_scope or "无权" in out_of_scope or "不可用" in out_of_scope

            async with sessions.begin() as db:
                await db.execute(delete(AgentShare).where(AgentShare.agent_id == 2, AgentShare.user_id == 1))
            revoked = await reader.ainvoke({"run_id": r1, "offset": 0, "limit": 100})
            assert "不可读取" in revoked or "无权" in revoked or "不可用" in revoked

    asyncio.run(exercise())
