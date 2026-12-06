# -*- coding: utf-8 -*-

"""工作区 Chunk-ID 句子级汇总溯源、局部错误容错与无硬编码对账回归测试。"""

import asyncio
from uuid import uuid4

from langchain_core.messages import AIMessage

from app.core.enums.run import RunState
from app.core.enums.workspace import WorkspaceCoordination, WorkspaceMode
from app.models.agent import AgentConfig
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.agent import AgentShare
from app.models.workspace import WorkspaceDispatch, WorkspaceThread
import app.services.workspace.coordination as workspace_coordination
import app.services.workspace.handoff as workspace_handoff
from tests.test_ag_ui import environment


def test_build_summary_chunks_preserves_full_sentences_without_splitting_negations() -> None:
    """分句切块保持否定前缀与数字在同一原子块内，并记录精确原文偏移。"""
    sources = [
        {
            "run_id": "r1",
            "agent_id": 1,
            "name": "成员甲",
            "answer": "经核查，实际并未产生差额 180 元。其余指标均正常！\n第二段说明如下。",
        },
    ]
    numbered, index = workspace_coordination.build_summary_chunks(sources)
    assert len(numbered) == 1
    chunks = numbered[0]["chunks"]
    assert [chunk["id"] for chunk in chunks] == ["S1-1", "S1-2", "S1-3"]
    assert chunks[0]["text"] == "经核查，实际并未产生差额 180 元。"
    assert chunks[1]["text"] == "其余指标均正常！"
    assert chunks[2]["text"] == "第二段说明如下。"
    for chunk in chunks:
        entry = index[chunk["id"]]
        assert sources[0]["answer"][entry["start"] : entry["end"]] == entry["text"]


def test_summarize_workspace_filters_invalid_chunk_ids_per_item_and_renders_verbatim() -> None:
    """单条非法或虚构块 ID 仅丢弃该条并计数，其余有效引用由服务端原句回填。"""

    class PartialBadSummary:
        async def ainvoke(self, _messages):
            return AIMessage(
                content=(
                    '{"synthesis":"综合结论如下 [1][2]。",'
                    '"citations":["S1-1","S99-1","bad-id","S2-1","S1-1"]}'
                ),
            )

    sources = [
        {
            "run_id": "run-1",
            "agent_id": 1,
            "name": "销售",
            "answer": "实际并未产生差额 180 元。本月已核销。",
        },
        {
            "run_id": "run-2",
            "agent_id": 2,
            "name": "运维",
            "answer": "服务可用率 99.95%。无告警。",
        },
    ]
    result = asyncio.run(workspace_coordination.summarize_workspace(PartialBadSummary(), "给出总结", sources, []))
    assert result["rejected_citations"] == 2
    assert [item["chunk_id"] for item in result["citations"]] == ["S1-1", "S2-1"]
    assert result["citations"][0]["text"] == "实际并未产生差额 180 元。"
    assert result["citations"][0]["run_id"] == "run-1"
    assert result["citations"][1]["text"] == "服务可用率 99.95%。"
    assert "### 成员交付引用" in result["answer"]
    assert "> 实际并未产生差额 180 元。" in result["answer"]
    assert "> 服务可用率 99\\.95\\%。" in result["answer"]
    assert "综合结论如下 [1][2]。" in result["answer"]


def test_workspace_assignment_context_no_longer_injects_financial_reconciliation(tmp_path) -> None:
    """多成员分工上下文不再向非财务平台强行注入财务对账提示。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _client, _headers):
            thread_id = str(uuid4())
            session_id = str(uuid4())
            run_id = str(uuid4())
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=1, name="开发", default_model_id=1, system_prompt=""))
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="研发协作", title_pending=False, version=2))
                db.add(
                    AgentSession(
                        id=session_id,
                        owner_id=1,
                        agent_id=1,
                        workspace_thread_id=thread_id,
                        workspace_turn=1,
                        thread_id=str(uuid4()),
                        title="设计接口",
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
                        state=RunState.QUEUED,
                    ),
                )
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp-no-recon",
                        mode=WorkspaceMode.COLLABORATE,
                        message="设计与实现登录功能",
                        coordination=WorkspaceCoordination.PENDING,
                        routing={
                            "assignments": [
                                {"agent_id": 1, "task": "设计接口", "deliverable": "OpenAPI 草案"},
                                {"agent_id": 2, "task": "编码实现", "deliverable": "服务端代码"},
                            ],
                        },
                    ),
                )
            async with sessions() as db:
                run = await db.get(AgentRun, run_id)
                docs, guidance = await workspace_handoff.workspace_assignment_context(db, run)
            assert len(docs) == 1
            assert guidance is not None
            assert "对账" not in guidance
            assert not hasattr(workspace_coordination, "parse_workspace_reconciliation")

    asyncio.run(exercise())


def test_workspace_projection_filters_revoked_citations(tmp_path) -> None:
    """撤销来源成员授权后，汇总中的 citations 按 run_id 同步过滤且不再返回 reconciliation。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            thread_id = str(uuid4())
            s1, s2 = str(uuid4()), str(uuid4())
            r1, r2 = str(uuid4()), str(uuid4())
            async with sessions.begin() as db:
                db.add(AgentConfig(id=2, owner_id=2, name="外部分析", default_model_id=1, system_prompt=""))
                db.add(AgentShare(agent_id=2, user_id=1))
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="权限过滤", title_pending=False, version=2))
                for sid, rid, aid in ((s1, r1, 1), (s2, r2, 2)):
                    db.add(
                        AgentSession(
                            id=sid,
                            owner_id=1,
                            agent_id=aid,
                            workspace_thread_id=thread_id,
                            workspace_turn=1,
                            thread_id=str(uuid4()),
                            title=f"任务-{aid}",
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
                            state=RunState.COMPLETED,
                        ),
                    )
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp-cite",
                        mode=WorkspaceMode.COLLABORATE,
                        message="联合汇报",
                        coordination=WorkspaceCoordination.COMPLETED,
                        routing={"agent_ids": [1, 2]},
                        summary={
                            "answer": "联合结论",
                            "sources": [
                                {"run_id": r1, "turn": 1, "agent_id": 1, "name": "内置"},
                                {"run_id": r2, "turn": 1, "agent_id": 2, "name": "外部分析"},
                            ],
                            "missing": [],
                            "citations": [
                                {"chunk_id": "S1-1", "source": 1, "run_id": r1, "text": "内部数据正常。"},
                                {"chunk_id": "S2-1", "source": 2, "run_id": r2, "text": "外部数据正常。"},
                            ],
                            "rejected_citations": 1,
                        },
                    ),
                )

            url = f"/api/v1/workspace/threads/{thread_id}"
            before = (await client.get(url, headers=headers)).json()["data"]["coordination"]["1"]["summary"]
            assert "reconciliation" not in before
            assert len(before["citations"]) == 2
            assert before["rejected_citations"] == 1

            async with sessions.begin() as db:
                from sqlalchemy import delete

                await db.execute(delete(AgentShare).where(AgentShare.agent_id == 2, AgentShare.user_id == 1))

            after = (await client.get(url, headers=headers)).json()["data"]["coordination"]["1"]["summary"]
            assert [item["run_id"] for item in after["citations"]] == [r1]
            assert after["answer"] == ""

    asyncio.run(exercise())
