# -*- coding: utf-8 -*-
"""协作空间共享黑板：O(1) 动态态势、中断语义、比例预算、resume 增量感知、快照与成员鉴权测试。"""

from __future__ import annotations

from datetime import timedelta
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
import pytest
from sqlalchemy import event, update

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import InterruptKind, RunExecutionPhase, RunState
from app.core.enums.space import SpaceFileSource, SpaceSenderType
from app.core.tenant import tenant_scope
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabFile, CollabMessage
from app.services.projects.files import archive_artifact_to_project
from app.services.projects.hooks import (
    register_project_session_digest_updater,
    unregister_project_session_digest_updater,
)
from app.services.runtime.contracts import iter_run_completion_hooks, iter_run_context_providers
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sessions.service import (
    SpaceTopicSessionSummary,
    create_space_topic_session,
    update_session_reply_digest,
)
from app.services.spaces import blackboard as space_blackboard
from app.services.spaces import router as space_router
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.hooks import (
    register_session_digest_updater,
    register_space_plugins,
    unregister_session_digest_updater,
)
from app.services.spaces.router import (
    AmbientRouteOut,
    build_space_blackboard_snapshot,
    derive_space_topic_title,
    evaluate_ambient_space_routing,
    resolve_ambient_routing_decision,
)
from app.services.spaces.service import allocate_space_seq
from app.services.spaces.timeline import dispatch_ambient_space_targets
from app.services.worker.admission import DatabaseRunQueue
from tests.spaces._helpers import publish_to_tenant
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.anyio
async def test_space_blackboard_o1_digest_zero_window_scan_and_interrupt_kind_semantics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证黑板 O(1) 读取 topic_digest_json/last_reply_preview 零扫描 yp_collab_message，并精确区分 waiting_human / coordinating_subagents / sleeping。"""
    async with v2_test_env(
        tmp_path,
        db_name="bb-o1-interrupts.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("alice")
        spec_id = (
            await env.client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "法务专员", "system_prompt": "法务专员", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(env.client, alice_h, "agent", spec_id)
        space_id = (
            await env.client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "O1黑板语义验证群",
                    "default_model_id": 1,
                    "auto_respond_mode": "smart_assist",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            s_human = await create_space_topic_session(db, space_id=space_id, creator_id=1, agent_id=spec_id, model_id=1, title="人工审批话题")
            s_deleg = await create_space_topic_session(db, space_id=space_id, creator_id=1, agent_id=spec_id, model_id=1, title="子代理汇总话题")
            s_timer = await create_space_topic_session(db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="定时休眠话题")
            s_idle = await create_space_topic_session(db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="已回填摘要话题")

            db.add_all(
                [
                    AgentRun(
                        id=str(uuid4()),
                        session_id=s_human.id,
                        thread_id=s_human.thread_id,
                        owner_id=1,
                        space_id=space_id,
                        agent_id=spec_id,
                        state=RunState.INTERRUPTED,
                        active_interrupt_kind=InterruptKind.USER_QUESTION.value,
                        request_key=f"req-{uuid4().hex}",
                    ),
                    AgentRun(
                        id=str(uuid4()),
                        session_id=s_deleg.id,
                        thread_id=s_deleg.thread_id,
                        owner_id=1,
                        space_id=space_id,
                        agent_id=spec_id,
                        state=RunState.INTERRUPTED,
                        active_interrupt_kind=InterruptKind.DELEGATION.value,
                        request_key=f"req-{uuid4().hex}",
                    ),
                    AgentRun(
                        id=str(uuid4()),
                        session_id=s_timer.id,
                        thread_id=s_timer.thread_id,
                        owner_id=1,
                        space_id=space_id,
                        agent_id=None,
                        state=RunState.INTERRUPTED,
                        active_interrupt_kind=InterruptKind.TIMER.value,
                        request_key=f"req-{uuid4().hex}",
                    ),
                ]
            )
            trigger_seq = await allocate_space_seq(db, space_id, 1)
            trigger_msg = CollabMessage(
                id=str(uuid4()),
                space_id=space_id,
                seq=trigger_seq,
                sender_type=SpaceSenderType.USER.value,
                sender_user_id=1,
                content="补充一下合同违约条款要求",
                mentions=[],
                artifact_ids=[],
                payload={},
            )
            db.add(trigger_msg)

        rich_summaries = [
            SpaceTopicSessionSummary(
                id=s_human.id,
                space_id=space_id,
                owner_id=1,
                agent_id=spec_id,
                model_id=1,
                thread_id=s_human.thread_id,
                title=s_human.title,
                archived=False,
                automation_id=None,
                version=1,
                created_at=now,
                updated_at=now,
                last_reply_preview="已整理风险点待确认",
            ),
            SpaceTopicSessionSummary(
                id=s_deleg.id,
                space_id=space_id,
                owner_id=1,
                agent_id=spec_id,
                model_id=1,
                thread_id=s_deleg.thread_id,
                title=s_deleg.title,
                archived=False,
                automation_id=None,
                version=1,
                created_at=now,
                updated_at=now,
                last_reply_preview="正在等待 3 个调研子代理返回",
            ),
            SpaceTopicSessionSummary(
                id=s_timer.id,
                space_id=space_id,
                owner_id=1,
                agent_id=None,
                model_id=1,
                thread_id=s_timer.thread_id,
                title=s_timer.title,
                archived=False,
                automation_id=None,
                version=1,
                created_at=now,
                updated_at=now,
                last_reply_preview="已设定 30 分钟后复查指标",
            ),
            SpaceTopicSessionSummary(
                id=s_idle.id,
                space_id=space_id,
                owner_id=1,
                agent_id=None,
                model_id=1,
                thread_id=s_idle.thread_id,
                title=s_idle.title,
                archived=False,
                automation_id=None,
                version=1,
                created_at=now,
                updated_at=now,
                topic_digest_json={
                    "goal": "核对华东Q4报表",
                    "latest_conclusion": "华东区差异已闭环清零",
                    "key_artifacts": ["east_q4.xlsx"],
                    "updated_at": now.isoformat(),
                },
            ),
        ]

        async def _fake_list_sessions(*args: Any, **kwargs: Any) -> list[SpaceTopicSessionSummary]:
            del args, kwargs
            return rich_summaries

        monkeypatch.setattr(space_blackboard, "list_space_topic_sessions", _fake_list_sessions)

        executed_sql: list[str] = []

        def _capture_sql(conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool) -> None:
            del conn, cursor, parameters, context, executemany
            executed_sql.append(statement)

        async with env.sessions() as db:
            bind = db.get_bind()
            sync_engine = bind.sync_engine if hasattr(bind, "sync_engine") else bind
            event.listen(sync_engine, "before_cursor_execute", _capture_sql)
            try:
                snap = await build_space_blackboard_snapshot(db, space_id, context_window=64_000)
            finally:
                event.remove(sync_engine, "before_cursor_execute", _capture_sql)

        # 全部会话已携带反范式摘要 -> 零 SQL 扫描 yp_collab_message！
        assert not any("yp_collab_message" in sql.lower() for sql in executed_sql), executed_sql
        assert snap.latest_msg_by_session[s_idle.id] == "华东区差异已闭环清零 [产物: east_q4.xlsx]"
        assert snap.latest_msg_by_session[s_human.id] == "已整理风险点待确认"

        topic_by_sid = {line.split(" | ")[0].removeprefix("- session_id="): line for line in snap.topic_lines if line.startswith("- session_id=")}
        assert "waiting_human(等待人工确认，不可直接续接)" in topic_by_sid[s_human.id]
        assert "coordinating_subagents(正在协同汇总子代理，可排队续接)" in topic_by_sid[s_deleg.id]
        assert "sleeping(休眠等待触发)" in topic_by_sid[s_timer.id]
        assert "华东区差异已闭环清零 [产物: east_q4.xlsx]" in topic_by_sid[s_idle.id]
        assert snap.busy_session_states[s_human.id] == RunState.INTERRUPTED.value
        assert snap.busy_session_states[s_deleg.id] == "coordinating_subagents"
        assert snap.busy_session_states[s_timer.id] == "sleeping"

        # 验证路由策略：waiting_human 禁止 continue（强转 new），coordinating_subagents 允许 continue 排队续接
        async with env.sessions() as db:
            msg_row = await db.get(CollabMessage, trigger_msg.id)
            assert msg_row is not None
            dec_human = await resolve_ambient_routing_decision(
                db,
                space_id,
                msg_row,
                AmbientRouteOut(
                    scene_analysis="尝试续接等待人工确认话题",
                    intent_kind="task_for_ai",
                    should_respond=True,
                    target_ref=f"agent:{spec_id}",
                    session_action="continue",
                    session_id=s_human.id,
                    topic_title="",
                ),
                runnable_agent_ids=frozenset({spec_id}),
            )
            dec_deleg = await resolve_ambient_routing_decision(
                db,
                space_id,
                msg_row,
                AmbientRouteOut(
                    scene_analysis="向正在协同汇总子代理的话题追加约束",
                    intent_kind="task_for_ai",
                    should_respond=True,
                    target_ref=f"agent:{spec_id}",
                    session_action="continue",
                    session_id=s_deleg.id,
                    topic_title="",
                ),
                runnable_agent_ids=frozenset({spec_id}),
            )
        assert dec_human is not None and dec_human.session_action == "new" and dec_human.session_id is None
        assert dec_deleg is not None and dec_deleg.session_action == "continue" and dec_deleg.session_id == s_deleg.id


@pytest.mark.anyio
async def test_proportional_budget_packing_and_overflow_navigation_summaries(tmp_path: Path) -> None:
    """验证 ProportionalContextBudgeter 动态比例装填：大窗口突破 10/32 硬上限，小窗口按预算折叠并输出溢出导航摘要。"""
    async with v2_test_env(
        tmp_path,
        db_name="bb-budget-overflow.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("alice")
        space_id = (
            await env.client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "动态预算验证群", "default_model_id": 1, "auto_respond_mode": "mention_only"},
            )
        ).json()["id"]

        # 1) 创建 18 个开放话题（突破原 open_sessions[:10] / limit=12 硬截断）
        async with env.sessions.begin() as db:
            for idx in range(18):
                await create_space_topic_session(
                    db,
                    space_id=space_id,
                    creator_id=1,
                    agent_id=None,
                    model_id=1,
                    title=f"开放话题编号_{idx:02d}_季度预算分析",
                )

        async with env.sessions() as db:
            large_snap = await build_space_blackboard_snapshot(db, space_id, context_window=128_000)
            small_snap = await build_space_blackboard_snapshot(db, space_id, context_window=2048)

        assert large_snap.topic_overflow_count == 0
        assert len(large_snap.topic_lines) == 18
        assert small_snap.topic_overflow_count > 0
        assert f"另有 {small_snap.topic_overflow_count} 个历史开放话题未展开" in small_snap.topic_lines[-1]

        # 2) 创建 40 条群聊消息（突破原 _CONTEXT_HISTORY_LIMIT = 32 硬截断）
        async with env.sessions.begin() as db:
            for idx in range(40):
                seq = await allocate_space_seq(db, space_id, 1)
                db.add(
                    CollabMessage(
                        id=str(uuid4()),
                        space_id=space_id,
                        seq=seq,
                        sender_type=SpaceSenderType.USER.value,
                        sender_user_id=1,
                        content=f"HIST_MSG_{idx:02d} 讨论项目进度细节",
                        mentions=[],
                        artifact_ids=[],
                        payload={},
                    )
                )
            trigger_seq = await allocate_space_seq(db, space_id, 1)
            run_id = str(uuid4())
            db.add(
                AgentRun(
                    id=run_id,
                    owner_id=1,
                    space_id=space_id,
                    thread_id=str(uuid4()),
                    state=RunState.QUEUED,
                    trigger_message_seq=trigger_seq,
                    triggered_by_user_id=1,
                    request_key=f"req-{uuid4().hex}",
                )
            )

        async with env.sessions() as db:
            run_row = await db.get(AgentRun, run_id)
            model_row = await db.get(ModelCatalog, 1)
            assert run_row is not None and model_row is not None

            model_row.context_window = 128_000
            large_contribs = [c for p in iter_run_context_providers() for c in await p(db, run_row, catalog_model=model_row, resume=False)]
            large_tl = next(d for c in large_contribs for d in c.documents if d.source == "collab_space_timeline")
            assert "HIST_MSG_00" in large_tl.content and "HIST_MSG_39" in large_tl.content
            assert "未展开" not in large_tl.content

            model_row.context_window = 2048
            small_contribs = [c for p in iter_run_context_providers() for c in await p(db, run_row, catalog_model=model_row, resume=False)]
            small_tl_docs = [d for c in small_contribs for d in c.documents if d.source == "collab_space_timeline"]
            assert small_tl_docs
            if len(small_tl_docs) == 1 and "条早期讨论未展开" in small_tl_docs[0].content:
                assert "HIST_MSG_39" in small_tl_docs[0].content
                assert "HIST_MSG_00" not in small_tl_docs[0].content
            else:
                from app.core.context_budget import ContextFragment, ContextLayer
                from app.services.harness.context import assemble_model_request_context

                frags = [
                    ContextFragment(
                        fragment_id=doc.fragment_id or f"space_tl:{idx}",
                        layer=ContextLayer(doc.layer) if doc.layer else ContextLayer.L4,
                        source_type=doc.source,
                        content=doc.content,
                        label=doc.title,
                        source_version=doc.source_version or "v1",
                        visibility_scope=doc.visibility_scope or f"space:{space_id}",
                        estimated_tokens=doc.estimated_tokens,
                    )
                    for idx, doc in enumerate(small_tl_docs)
                ]
                assembled = assemble_model_request_context(
                    base_messages=[],
                    extra_fragments=frags,
                    context_window=2048,
                    enforce_window=True,
                )
                assert assembled.report.final_estimated_tokens <= 2048
                assert assembled.report.dropped or any("HIST_MSG_39" in str(m) for m in assembled.messages)


@pytest.mark.anyio
async def test_resume_incremental_delta_change_summary_and_topic_digest_callbacks(tmp_path: Path) -> None:
    """验证 resume=True 空间/项目增量黑板感知、归档自动生成 change_summary 以及话题滚动摘要回调。"""
    async with v2_test_env(
        tmp_path,
        db_name="bb-resume-summary-digest.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("alice")
        space_id = (
            await env.client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "恢复增量与摘要群", "default_model_id": 1, "auto_respond_mode": "mention_only", "member_user_ids": [2]},
            )
        ).json()["id"]

        project_id = (await env.client.post("/api/v2/projects", headers=alice_h, json={"name": "恢复增量项目"})).json()["id"]

        t0 = shanghai_now(naive=True) - timedelta(minutes=10)
        t1 = t0 + timedelta(minutes=2)
        t2 = t0 + timedelta(minutes=5)

        async with env.sessions.begin() as db:
            # 1) 空间：旧文件 old.md + 主运行 run_1（完成前挂起）+ 新消息/新文件/同伴运行
            old_art = Artifact(
                id=str(uuid4()),
                owner_id=1,
                filename="old.md",
                media_type="text/markdown",
                byte_size=64,
                sha256="a" * 64,
                storage_key="s3/old.md",
                source=ArtifactOrigin.UPLOAD.value,
                state=ArtifactState.READY.value,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            new_art = Artifact(
                id=str(uuid4()),
                owner_id=1,
                filename="report.md",
                media_type="text/markdown",
                byte_size=128,
                sha256="b" * 64,
                storage_key="s3/report.md",
                source=ArtifactOrigin.GENERATED.value,
                state=ArtifactState.READY.value,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            db.add_all([old_art, new_art])
            await db.flush()

            f_old = await archive_artifact_to_space(
                db,
                space_id=space_id,
                artifact_id=old_art.id,
                filename="old.md",
                media_type="text/markdown",
                byte_size=64,
                source_type=SpaceFileSource.USER_UPLOAD,
                producer_user_id=1,
            )
            f_old.create_time = t0
            f_old.update_time = t0

            sess = await create_space_topic_session(db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="财务复核话题")
            trig_seq = await allocate_space_seq(db, space_id, 1)
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=space_id,
                    seq=trig_seq,
                    sender_type=SpaceSenderType.USER.value,
                    sender_user_id=1,
                    content="请复核华东区财务报表",
                    mentions=[],
                    artifact_ids=[],
                    payload={},
                    create_time=t1,
                )
            )
            run_1 = AgentRun(
                id=str(uuid4()),
                session_id=sess.id,
                thread_id=sess.thread_id,
                owner_id=1,
                space_id=space_id,
                state=RunState.INTERRUPTED,
                active_interrupt_kind=InterruptKind.TOOL_APPROVAL.value,
                trigger_message_seq=trig_seq,
                triggered_by_user_id=1,
                request_key=f"req-{uuid4().hex}",
                create_time=t1,
                update_time=t1,
            )
            peer_run = AgentRun(
                id=str(uuid4()),
                session_id=sess.id,
                thread_id=str(uuid4()),
                owner_id=2,
                space_id=space_id,
                state=RunState.RUNNING,
                triggered_by_user_id=2,
                request_key=f"req-{uuid4().hex}",
                create_time=t2,
            )
            db.add_all([run_1, peer_run])
            await db.flush()
            db.add_all(
                [
                    AgentRunMessage(run_id=run_1.id, owner_id=1, role=MessageRole.USER.value, content="请复核华东区财务报表并产出对账报告"),
                    AgentRunMessage(
                        run_id=run_1.id,
                        owner_id=1,
                        role=MessageRole.ASSISTANT.value,
                        content="已完成华东区财务对账，发现 2 笔差异。详见附件说明。",
                    ),
                    AgentRunMessage(run_id=peer_run.id, owner_id=2, role=MessageRole.USER.value, content="同步核对华南区凭证"),
                ]
            )
            await db.flush()

            # 归档交付物时不显式传 change_summary -> 自动从关联运行答复首句提取 <=200 字摘要
            f_new = await archive_artifact_to_space(
                db,
                space_id=space_id,
                artifact_id=new_art.id,
                filename="report.md",
                media_type="text/markdown",
                byte_size=128,
                source_type=SpaceFileSource.AGENT_GENERATED,
                producer_user_id=1,
                run_id=run_1.id,
                message_seq=trig_seq + 1,
            )
            f_new.create_time = t2
            f_new.update_time = t2
            assert f_new.change_summary == "已完成华东区财务对账，发现 2 笔差异。"
            assert len(f_new.change_summary) <= 200
            assert f_old.change_summary and "old.md" in f_old.change_summary

            # 挂起期间新消息
            delta_seq = await allocate_space_seq(db, space_id, 1)
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=space_id,
                    seq=delta_seq,
                    sender_type=SpaceSenderType.USER.value,
                    sender_user_id=2,
                    content="RESUME_NEW_MSG_888 补发一条最新口径变更",
                    mentions=[],
                    artifact_ids=[],
                    payload={},
                    create_time=t2,
                )
            )

            # 2) 项目：旧文件 + 项目运行 + 挂起后新增文件（自动生成 change_summary）与同伴项目运行
            p_old_art = Artifact(
                id=str(uuid4()),
                owner_id=1,
                filename="p_old.md",
                media_type="text/markdown",
                byte_size=32,
                sha256="c" * 64,
                storage_key="s3/p_old.md",
                source=ArtifactOrigin.UPLOAD.value,
                state=ArtifactState.READY.value,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            p_new_art = Artifact(
                id=str(uuid4()),
                owner_id=1,
                filename="p_new.md",
                media_type="text/markdown",
                byte_size=96,
                sha256="d" * 64,
                storage_key="s3/p_new.md",
                source=ArtifactOrigin.GENERATED.value,
                state=ArtifactState.READY.value,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            db.add_all([p_old_art, p_new_art])
            await db.flush()

            pf_old = await archive_artifact_to_project(
                db,
                project_id=project_id,
                owner_id=1,
                artifact_id=p_old_art.id,
                filename="p_old.md",
                media_type="text/markdown",
                byte_size=32,
                source_type=WorkspaceFileSource.USER_UPLOAD,
            )
            pf_old.create_time = t0
            pf_old.update_time = t0

            proj_sess_id = str(uuid4())
            proj_run = AgentRun(
                id=str(uuid4()),
                session_id=proj_sess_id,
                thread_id=str(uuid4()),
                owner_id=1,
                project_id=project_id,
                state=RunState.INTERRUPTED,
                active_interrupt_kind=InterruptKind.USER_QUESTION.value,
                request_key=f"req-{uuid4().hex}",
                create_time=t1,
                update_time=t1,
            )
            proj_peer = AgentRun(
                id=str(uuid4()),
                session_id=str(uuid4()),
                thread_id=str(uuid4()),
                owner_id=1,
                project_id=project_id,
                display_name="并行调研任务",
                state=RunState.RUNNING,
                request_key=f"req-{uuid4().hex}",
                create_time=t2,
            )
            db.add_all([proj_run, proj_peer])
            await db.flush()
            db.add_all(
                [
                    AgentRunMessage(run_id=proj_run.id, owner_id=1, role=MessageRole.USER.value, content="梳理项目架构评审结论"),
                    AgentRunMessage(run_id=proj_run.id, owner_id=1, role=MessageRole.ASSISTANT.value, content="核心结论：采用事件驱动解耦。更多细节见正文。"),
                ]
            )
            await db.flush()

            pf_new = await archive_artifact_to_project(
                db,
                project_id=project_id,
                owner_id=1,
                artifact_id=p_new_art.id,
                filename="p_new.md",
                media_type="text/markdown",
                byte_size=96,
                source_type=WorkspaceFileSource.AGENT_GENERATED,
                run_id=proj_run.id,
            )
            pf_new.create_time = t2
            pf_new.update_time = t2
            assert pf_new.change_summary == "核心结论：采用事件驱动解耦。"

        # 验证 resume=True 空间增量上下文 & 黑板展示 change_summary
        async with env.sessions() as db:
            r1 = await db.get(AgentRun, run_1.id)
            pr1 = await db.get(AgentRun, proj_run.id)
            model = await db.get(ModelCatalog, 1)
            assert r1 is not None and pr1 is not None and model is not None

            space_delta_contribs = [c for p in iter_run_context_providers() for c in await p(db, r1, catalog_model=model, resume=True)]
            space_delta_docs = {d.source: d.content for c in space_delta_contribs for d in c.documents}
            assert "collab_space_timeline_delta" in space_delta_docs
            assert "RESUME_NEW_MSG_888" in space_delta_docs["collab_space_timeline_delta"]
            assert "collab_space_files_delta" in space_delta_docs
            assert "report.md" in space_delta_docs["collab_space_files_delta"]
            assert "已完成华东区财务对账，发现 2 笔差异。" in space_delta_docs["collab_space_files_delta"]
            assert "old.md" not in space_delta_docs["collab_space_files_delta"]
            assert "collab_space_blackboard_tasks" in space_delta_docs
            assert peer_run.id in space_delta_docs["collab_space_blackboard_tasks"]

            snap = await build_space_blackboard_snapshot(db, space_id)
            assert any("report.md (v1, 来源=群助手) | 摘要=已完成华东区财务对账，发现 2 笔差异。" in line for line in snap.deliverable_lines)

            proj_delta_contribs = [c for p in iter_run_context_providers() for c in await p(db, pr1, catalog_model=model, resume=True)]
            proj_delta_docs = {d.source: d.content for c in proj_delta_contribs for d in c.documents}
            assert "project_files_delta" in proj_delta_docs
            assert "p_new.md" in proj_delta_docs["project_files_delta"]
            assert "核心结论：采用事件驱动解耦。" in proj_delta_docs["project_files_delta"]
            assert "p_old.md" not in proj_delta_docs["project_files_delta"]
            assert "project_active_tasks_delta" in proj_delta_docs
            assert proj_peer.id in proj_delta_docs["project_active_tasks_delta"]

        # 验证运行完成钩子写入结构化 topic_digest（空间 + 项目双回调）
        space_digests: list[dict[str, Any]] = []
        project_digests: list[dict[str, Any]] = []

        async def _capture_space_digest(db, session_id: str, *, reply_seq=None, reply_preview=None, topic_digest=None) -> None:
            del db
            space_digests.append({"session_id": session_id, "reply_seq": reply_seq, "reply_preview": reply_preview, "topic_digest": topic_digest})

        async def _capture_project_digest(db, session_id: str, *, reply_seq=None, reply_preview=None, topic_digest=None) -> None:
            del db
            project_digests.append({"session_id": session_id, "reply_seq": reply_seq, "reply_preview": reply_preview, "topic_digest": topic_digest})

        register_session_digest_updater(_capture_space_digest)
        register_project_session_digest_updater(_capture_project_digest)
        try:
            completed_at = shanghai_now(naive=True)
            async with env.sessions.begin() as db:
                r1 = await db.get(AgentRun, run_1.id)
                pr1 = await db.get(AgentRun, proj_run.id)
                assert r1 is not None and pr1 is not None
                for hook in iter_run_completion_hooks():
                    await hook(db, r1, completed_at)
                    await hook(db, pr1, completed_at)
        finally:
            unregister_session_digest_updater()
            unregister_project_session_digest_updater()

        assert len(space_digests) == 1
        assert space_digests[0]["session_id"] == sess.id
        assert isinstance(space_digests[0]["reply_seq"], int) and space_digests[0]["reply_seq"] > 0
        assert "已完成华东区财务对账" in (space_digests[0]["reply_preview"] or "")
        assert space_digests[0]["topic_digest"]["goal"] == "请复核华东区财务报表并产出对账报告"
        assert "已完成华东区财务对账" in space_digests[0]["topic_digest"]["latest_conclusion"]
        assert space_digests[0]["topic_digest"]["updated_at"] == completed_at.isoformat()

        assert len(project_digests) == 1
        assert project_digests[0]["session_id"] == proj_sess_id
        assert project_digests[0]["topic_digest"]["goal"] == "梳理项目架构评审结论"
        assert "采用事件驱动解耦" in project_digests[0]["topic_digest"]["latest_conclusion"]


@pytest.mark.slow
@pytest.mark.anyio
async def test_space_blackboard_snapshot_exposes_delegation_cards_inflight_progress_files_and_peer_context(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证单一真相源派生共享黑板：委派名片、在途任务进度、共享成果文件、路由提示注入与同伴运行上下文感知。"""
    assert derive_space_topic_title("@产品经理 帮我设计一个todolist", "产品经理") == "帮我设计一个todolist"

    async with v2_test_env(
        tmp_path,
        db_name="spaces-blackboard.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_resp = await client.post(
            "/api/v2/agents",
            headers=alice_h,
            json={
                "name": "产品经理",
                "description": "负责需求分析与产品原型",
                "system_prompt": "擅长产品设计",
                "default_model_id": 1,
                "delegation_card": {
                    "delegation_mode": "auto_routable",
                    "when_to_use": "PRD撰写、产品功能设计",
                    "non_goals": "后端数据库运维",
                    "output_contract": "输出结构化PRD文档",
                },
            },
        )
        assert spec_resp.status_code == 201, spec_resp.text
        spec_id = spec_resp.json()["id"]
        await publish_to_tenant(client, alice_h, "agent", spec_id)

        created = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "黑板感知测试群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "router_model_id": 1,
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id}],
            },
        )
        assert created.status_code == 201, created.text
        space_id = created.json()["id"]

        # 1) 写入共享成果文件（含 READY 产物记录），并启动一个正在运行的「产品经理」任务（带 task_list 进度）
        async with env.sessions() as db:
            roadmap_art_id = str(uuid4())
            db.add(
                Artifact(
                    id=roadmap_art_id,
                    tenant_id=1,
                    owner_id=1,
                    filename="roadmap_v1.md",
                    media_type="text/markdown",
                    byte_size=1024,
                    sha256="a" * 64,
                    storage_key=f"space/{roadmap_art_id}",
                    source=ArtifactOrigin.GENERATED.value,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    state=ArtifactState.READY.value,
                    status=1,
                    is_deleted=0,
                )
            )
            await db.flush()
            await archive_artifact_to_space(
                db,
                space_id=space_id,
                artifact_id=roadmap_art_id,
                filename="roadmap_v1.md",
                media_type="text/markdown",
                byte_size=1024,
                source_type=SpaceFileSource.AGENT_GENERATED,
                producer_agent_id=spec_id,
            )
            await db.commit()

        send_pm = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@产品经理 撰写Todolist产品PRD", "mention_agent_ids": [spec_id]},
        )
        assert send_pm.status_code == 201, send_pm.text
        pm_run_info = send_pm.json()["runs"][0]
        pm_run_id = pm_run_info["run_id"]
        pm_session_id = pm_run_info["session_id"]

        queue = DatabaseRunQueue(env.sessions)
        claimed = await queue.claim_batch(4, include_approved=True)
        assert [c.run.id for c in claimed] == [pm_run_id]

        async with env.sessions() as db:
            r1 = await db.get(AgentRun, pm_run_id)
            assert r1 is not None
            r1.task_list = {
                "version": 1,
                "revision": 1,
                "items": [
                    {"id": "1", "title": "梳理用户画像", "status": "completed"},
                    {"id": "2", "title": "撰写核心PRD", "status": "in_progress"},
                ],
            }
            await db.commit()

        # 2) 验证 build_space_blackboard_snapshot 完整投影委派卡、在途进度与桌面成果文件
        async with env.sessions() as db:
            snap = await build_space_blackboard_snapshot(db, space_id)
        roster_text = "\n".join(snap.roster_lines)
        topic_text = "\n".join(snap.topic_lines)
        file_text = "\n".join(snap.deliverable_lines)
        assert "适用场景=PRD撰写、产品功能设计" in roster_text
        assert "非职责=后端数据库运维" in roster_text
        assert "list_workspace_tasks" in roster_text
        assert pm_session_id in topic_text
        assert "running" in topic_text
        assert "已完成 1/2（进行中：撰写核心PRD）" in topic_text
        assert "roadmap_v1.md (v1, 来源=产品经理)" in file_text

        # 3) 验证 evaluate_ambient_space_routing 将四大黑板段送给路由器，并支持补充在途话题排队续接而非撞车新开
        supp_msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "顺便把子任务功能也写进这份PRD里"},
        )
        assert supp_msg.status_code == 201, supp_msg.text
        supp_seq = supp_msg.json()["message"]["seq"]

        captured_prompts: list[str] = []

        def _router_fn(messages, info: AgentInfo) -> ModelResponse:
            for msg in messages:
                for pt in getattr(msg, "parts", ()):
                    if hasattr(pt, "content") and isinstance(pt.content, str):
                        captured_prompts.append(pt.content)
            payload = {
                "scene_analysis": "补充正在进行的 PRD 话题要求，排队续接同一会话",
                "intent_kind": "task_for_ai",
                "should_respond": True,
                "target_ref": f"agent:{spec_id}",
                "session_action": "continue",
                "session_id": pm_session_id,
                "topic_title": "",
            }
            if info.output_tools:
                return ModelResponse(
                    parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=payload)]
                )
            return ModelResponse(parts=[TextPart(content=json.dumps(payload, ensure_ascii=False))])

        monkeypatch.setattr(space_router, "build_chat_model", lambda *a, **kw: FunctionModel(_router_fn))

        async with env.sessions() as db:
            spawned = await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=supp_seq,
                dispatch_fn=dispatch_ambient_space_targets,
            )
        assert len(spawned) == 1
        assert spawned[0].session_id == pm_session_id
        joined_prompt = "\n".join(captured_prompts)
        assert "【共享黑板 · 入驻智能体与职责卡】" in joined_prompt
        assert "【共享黑板 · 开放话题与在途任务实时看板】" in joined_prompt
        assert "【共享黑板 · 当前在途与排队任务明细】" in joined_prompt
        assert "【共享黑板 · 桌面最新共享文件成果】" in joined_prompt
        assert "<historical_context>" in joined_prompt
        assert "<target_utterance>" in joined_prompt
        assert "<<<UNTRUSTED_TARGET_MESSAGE:" in joined_prompt
        assert "已完成 1/2（进行中：撰写核心PRD）" in joined_prompt

        # 4) 验证同伴运行（群助手）被唤醒时，_space_run_context_provider 自动注入空间其他在途任务看板（不含自身）
        ask_assistant = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@群助手 现在产品经理做到哪了", "mention_space_assistant": True},
        )
        assert ask_assistant.status_code == 201, ask_assistant.text
        assistant_run_id = ask_assistant.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            run_2 = await db.get(AgentRun, assistant_run_id)
            assert run_2 is not None
            contribs = []
            for provider in iter_run_context_providers():
                contribs.extend(await provider(db, run_2, catalog_model=None, resume=False))
            all_docs = [doc for c in contribs for doc in c.documents]
            bb_doc = next(d for d in all_docs if d.source == "collab_space_blackboard_tasks")
            assert pm_run_id in bb_doc.content
            assert "已完成 1/2（进行中：撰写核心PRD）" in bb_doc.content
            assert assistant_run_id not in bb_doc.content
            topics_doc = next(d for d in all_docs if d.source == "collab_space_blackboard_topics")
            assert pm_session_id in topics_doc.content
            assert "已完成 1/2（进行中：撰写核心PRD）" in topics_doc.content
            files_doc = next(d for d in all_docs if d.source == "collab_space_files")
            assert "/input/roadmap_v1.md" in files_doc.content
            assert "类型=text/markdown" in files_doc.content


@pytest.mark.anyio
async def test_space_blackboard_endpoint_and_membership_boundary(tmp_path: Path) -> None:
    """验证 GET /api/v2/spaces/{space_id}/blackboard 成员鉴权、开放话题、在途任务与群共享文件摘要。"""
    register_space_plugins()
    users = (
        TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="outsider", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="space_bb.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        sp = (await env.client.post("/api/v2/spaces", json={"title": "架构评审群"}, headers=env.auth("owner"))).json()
        space_id = sp["id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                topic = await create_space_topic_session(
                    db,
                    space_id=space_id,
                    creator_id=1,
                    agent_id=None,
                    model_id=1,
                    title="黑板方案讨论",
                )
                await update_session_reply_digest(
                    db,
                    topic.id,
                    reply_seq=1,
                    reply_preview="已确认采用统一结构化黑板快照",
                    topic_digest={
                        "goal": "确定黑板接口契约",
                        "latest_conclusion": "已确认采用统一结构化黑板快照",
                        "key_artifacts": ["blackboard-rfc.md"],
                        "updated_at": shanghai_now(naive=True).isoformat(),
                    },
                )
                sp_run = await create_run(
                    db,
                    1,
                    session_id=topic.id,
                    thread_id=topic.thread_id,
                    space_id=space_id,
                    triggered_by_user_id=1,
                    agent_id=None,
                    agent_system_prompt="",
                    agent_max_output_tokens=2048,
                    model_id=1,
                    display_name="整理黑板评审纪要",
                    input_text="请整理黑板评审纪要",
                    request_key="space-run-1",
                )
                sp_run = await claim_run(db, sp_run.id)
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == sp_run.id)
                    .values(execution_phase=RunExecutionPhase.COMPACTING.value)
                )
                cf_art = str(uuid4())
                pending_art = str(uuid4())
                internal_art = str(uuid4())
                db.add_all(
                    [
                        Artifact(
                            id=cf_art,
                            tenant_id=1,
                            owner_id=1,
                            run_id=sp_run.id,
                            publication_key="pub-space-ready-1",
                            filename="blackboard-rfc.md",
                            media_type="text/markdown",
                            byte_size=4096,
                            sha256="e" * 64,
                            storage_key=f"space/{cf_art}",
                            source=ArtifactOrigin.GENERATED.value,
                            visibility=ArtifactVisibility.DELIVERABLE.value,
                            state=ArtifactState.READY.value,
                            status=1,
                            is_deleted=0,
                        ),
                        Artifact(
                            id=pending_art,
                            tenant_id=1,
                            owner_id=1,
                            run_id=sp_run.id,
                            publication_key="pub-space-pending-1",
                            filename="draft-not-ready.md",
                            media_type="text/markdown",
                            byte_size=128,
                            sha256="f" * 64,
                            storage_key=f"space/{pending_art}",
                            source=ArtifactOrigin.GENERATED.value,
                            visibility=ArtifactVisibility.DELIVERABLE.value,
                            state=ArtifactState.PENDING.value,
                            status=1,
                            is_deleted=0,
                        ),
                        Artifact(
                            id=internal_art,
                            tenant_id=1,
                            owner_id=1,
                            run_id=sp_run.id,
                            publication_key="pub-space-internal-1",
                            filename="secret-internal-notes.md",
                            media_type="text/markdown",
                            byte_size=256,
                            sha256="1" * 64,
                            storage_key=f"space/{internal_art}",
                            source=ArtifactOrigin.GENERATED.value,
                            visibility=ArtifactVisibility.INTERNAL.value,
                            state=ArtifactState.READY.value,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )
                await db.flush()
                db.add_all(
                    [
                        CollabFile(
                            id=str(uuid4()),
                            tenant_id=1,
                            space_id=space_id,
                            artifact_id=cf_art,
                            filename="blackboard-rfc.md",
                            media_type="text/markdown",
                            byte_size=4096,
                            version_no=1,
                            is_latest=True,
                            source_type=SpaceFileSource.AGENT_GENERATED.value,
                            producer_user_id=1,
                            producer_agent_id=None,
                            run_id=sp_run.id,
                            change_summary="汇总三类作用域黑板字段与 SSE 事件契约",
                            status=1,
                            is_deleted=0,
                        ),
                        CollabFile(
                            id=str(uuid4()),
                            tenant_id=1,
                            space_id=space_id,
                            artifact_id=pending_art,
                            filename="draft-not-ready.md",
                            media_type="text/markdown",
                            byte_size=128,
                            version_no=1,
                            is_latest=True,
                            source_type=SpaceFileSource.AGENT_GENERATED.value,
                            producer_user_id=1,
                            producer_agent_id=None,
                            run_id=sp_run.id,
                            change_summary="未就绪草稿不应泄露",
                            status=1,
                            is_deleted=0,
                        ),
                        CollabFile(
                            id=str(uuid4()),
                            tenant_id=1,
                            space_id=space_id,
                            artifact_id=internal_art,
                            filename="secret-internal-notes.md",
                            media_type="text/markdown",
                            byte_size=256,
                            version_no=1,
                            is_latest=True,
                            source_type=SpaceFileSource.AGENT_GENERATED.value,
                            producer_user_id=1,
                            producer_agent_id=None,
                            run_id=sp_run.id,
                            change_summary="受限内部文件不应泄露",
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )

        # 非成员不可访问
        deny = await env.client.get(f"/api/v2/spaces/{space_id}/blackboard", headers=env.auth("outsider"))
        assert deny.status_code == 404

        ok = await env.client.get(f"/api/v2/spaces/{space_id}/blackboard", headers=env.auth("owner"))
        assert ok.status_code == 200
        data = ok.json()
        assert data["scope_kind"] == "space"
        assert data["space_id"] == space_id
        assert data["space_title"] == "架构评审群"
        assert data["fingerprint"]
        assert data["topic_digest"] is None
        assert len(data["active_tasks"]) == 1
        assert data["active_tasks"][0]["relation"] == "space_task"
        assert data["active_tasks"][0]["status_label"] == "整理上下文中"
        assert len(data["related_topics"]) == 1
        assert data["related_topics"][0]["title"] == "黑板方案讨论"
        assert data["related_topics"][0]["busy_state"] == "running"
        assert data["related_topics"][0]["goal"] == "确定黑板接口契约"
        assert data["related_topics"][0]["latest_conclusion"] == "已确认采用统一结构化黑板快照"
        assert len(data["shared_files"]) == 1
        assert data["shared_files"][0]["filename"] == "blackboard-rfc.md"
        assert data["shared_files"][0]["sandbox_path"] == "/input/blackboard-rfc.md"
        assert data["shared_files"][0]["change_summary"] == "汇总三类作用域黑板字段与 SSE 事件契约"
        assert data["rendered_prompt"]
        # 验证未就绪（PENDING）与内部受限（INTERNAL）文件绝不泄露至空间黑板
        leaked_names = {item["filename"] for item in data["shared_files"]}
        assert "draft-not-ready.md" not in leaked_names
        assert "secret-internal-notes.md" not in leaked_names

        # 验证群执行态 RunContextProvider 注入的三块黑板文档（含新增 collab_space_blackboard_topics）与 rendered_prompt 严格逐字同源
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                observer_run = await create_run(
                    db,
                    1,
                    session_id=topic.id,
                    thread_id=topic.thread_id,
                    space_id=space_id,
                    triggered_by_user_id=1,
                    agent_id=None,
                    agent_system_prompt="",
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="查看群内当前黑板态势",
                    request_key="space-run-observer-1",
                    allow_thread_queue=True,
                )
        async with env.sessions() as db:
            obs_db = await db.get(AgentRun, observer_run.id)
            model_db = await db.get(ModelCatalog, 1)
            assert obs_db is not None and model_db is not None
            space_docs = {
                doc.source: doc.content
                for provider in iter_run_context_providers()
                for contrib in await provider(db, obs_db, catalog_model=model_db, resume=False)
                for doc in contrib.documents
            }
            assert "collab_space_blackboard_tasks" in space_docs
            assert "collab_space_blackboard_topics" in space_docs
            assert "collab_space_files" in space_docs
            assert space_docs["collab_space_blackboard_tasks"] in data["rendered_prompt"]
            assert space_docs["collab_space_blackboard_topics"] in data["rendered_prompt"]
            assert space_docs["collab_space_files"] in data["rendered_prompt"]
            assert '目标="确定黑板接口契约"' in space_docs["collab_space_blackboard_topics"]
            assert '进展="已确认采用统一结构化黑板快照"' in space_docs["collab_space_blackboard_topics"]
            assert "/input/blackboard-rfc.md" in space_docs["collab_space_files"]
            assert observer_run.id not in space_docs["collab_space_blackboard_tasks"]
