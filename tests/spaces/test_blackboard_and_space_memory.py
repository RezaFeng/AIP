# -*- coding: utf-8 -*-
"""Wave 2 验收测试：空间/项目共享黑板 O(1) 动态态势、中断语义纠偏、动态比例预算、resume 增量感知、自动摘要与记忆全链路合龙。"""

from __future__ import annotations

import ast
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic_ai.messages import ModelRequest, UserPromptPart
from sqlalchemy import event, select

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.memory import MemoryItemState, MemoryJobKind, MemoryReviewDecision, MemoryScopeKind, MemorySourceState, MemorySourceType
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.core.enums.space import SpaceFileSource, SpaceSenderType
from app.core.tenant import tenant_scope
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.models.project import Project
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage, RunInterrupt
from app.models.space import CollabMessage
from app.schemas.memory import MemoryReviewIn
from app.schemas.space import SpaceMessageCreateIn
from app.services.memory.hooks import (
    get_memory_wire_request_enricher,
    load_session_message_sources,
    load_space_message_sources,
    register_memory_plugins,
)
from app.services.memory.protocols import MemoryProposalDraft
from app.services.memory.service import (
    MemoryActor,
    ScopeKey,
    drain_memory_jobs,
    memory_runtime_or_none,
    recall_for_run,
    review_memory_proposal,
)
from app.services.projects.files import archive_artifact_to_project
from app.services.projects.hooks import (
    register_project_session_digest_updater,
    unregister_project_session_digest_updater,
)
from app.services.projects.service import update_project
from app.schemas.project import ProjectUpdateIn
from app.services.runs.hooks import (
    RunSourceRecord,
    iter_run_completion_hooks,
    iter_run_context_providers,
    iter_run_source_extraction_listeners,
    iter_wire_request_enrichers,
)
from app.services.sessions.service import create_space_topic_session
from app.services.spaces import blackboard as space_blackboard
from app.services.spaces.files import archive_artifact_to_space
from app.services.spaces.hooks import (
    register_session_digest_updater,
    unregister_session_digest_updater,
)
from app.services.spaces.router import (
    AmbientRouteOut,
    build_space_blackboard_snapshot,
    resolve_ambient_routing_decision,
)
from app.services.spaces.service import allocate_space_seq
from app.services.spaces.timeline import (
    notify_space_lifecycle,
    post_space_message,
    withdraw_space_message,
)
from tests.memory.support import OWNER, PROJECT_1, SPACE_1, StubExtractor, memory_test_env
from tests.support.v2 import TestUserSpec, v2_test_env

REPO_ROOT = Path(__file__).resolve().parents[2]
_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


def test_blackboard_no_window_function_no_hardcoded_caps_and_zero_reverse_memory_imports() -> None:
    """静态守护：router 废除 ROW_NUMBER 窗口函数、移除固定条数硬截断，且 spaces/projects 零导入 memory。"""
    router_src = (REPO_ROOT / "app" / "services" / "spaces" / "router.py").read_text(encoding="utf-8")
    assert "row_number" not in router_src.lower()
    assert ".over(" not in router_src
    assert "open_sessions[:10]" not in router_src
    assert "idle_sessions[:8]" not in router_src
    assert "select(CollabFile)" not in router_src

    bb_src = (REPO_ROOT / "app" / "services" / "spaces" / "blackboard.py").read_text(encoding="utf-8")
    assert "row_number" not in bb_src.lower()
    assert ".over(" not in bb_src
    assert "select(CollabFile)" not in bb_src

    exec_src = (REPO_ROOT / "app" / "services" / "spaces" / "routing_executor.py").read_text(encoding="utf-8")
    assert "create_run" not in exec_src

    hooks_src = (REPO_ROOT / "app" / "services" / "spaces" / "hooks.py").read_text(encoding="utf-8")
    assert "_CONTEXT_HISTORY_LIMIT" not in hooks_src
    assert "if run.space_id is None or resume:" not in hooks_src

    for rel_dir in ("app/services/spaces", "app/services/projects"):
        for path in sorted((REPO_ROOT / rel_dir).glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module:
                    assert not node.module.startswith("app.services.memory"), f"禁止反向导入 memory: {path}:{node.lineno}"
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not alias.name.startswith("app.services.memory"), f"禁止反向导入 memory: {path}:{node.lineno}"


@dataclass(frozen=True, slots=True)
class _RichTopicSummary:
    """模拟合入 inbox-dag 后的带反范式摘要字段的 SpaceTopicSessionSummary。"""

    id: str
    space_id: str
    owner_id: int
    agent_id: int | None
    model_id: int | None
    thread_id: str
    title: str
    archived: bool
    automation_id: str | None
    version: int
    created_at: datetime
    updated_at: datetime
    last_reply_seq: int | None = None
    last_reply_preview: str | None = None
    topic_digest_json: dict[str, Any] | None = None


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
                json={"name": "法务专员", "system_prompt": "法务专员", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]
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
            _RichTopicSummary(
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
            _RichTopicSummary(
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
            _RichTopicSummary(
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
            _RichTopicSummary(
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

        async def _fake_list_sessions(*args: Any, **kwargs: Any) -> list[_RichTopicSummary]:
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
            small_tl = next(d for c in small_contribs for d in c.documents if d.source == "collab_space_timeline")
            assert "HIST_MSG_39" in small_tl.content
            assert "HIST_MSG_00" not in small_tl.content
            assert "条早期讨论未展开" in small_tl.content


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


@pytest.mark.anyio
async def test_space_memory_end_to_end_extract_withdraw_invalidation_and_wire_enricher(tmp_path: Path) -> None:
    """验证记忆全链路合龙：群消息入库→提炼→审核→撤回失效、来源解析器、RunSourceExtractionListener、归档停用及 WireRequestEnricher 动态注入。"""
    extractor = StubExtractor(
        drafts=[
            MemoryProposalDraft(
                kind="decision",
                subject="华东验收口径",
                claim="华东区月度对账统一按含税金额口径结算",
                source_refs=("S1",),
                long_term=True,
            )
        ]
    )
    prev_runtime = memory_runtime_or_none()
    async with memory_test_env(tmp_path, extractor=extractor) as m:
        register_memory_plugins(m.deps)
        try:
            # 1) 验证 WireRequestEnricher 与 RunSourceExtractionListener 已正式挂载
            assert get_memory_wire_request_enricher() in iter_wire_request_enrichers()
            assert len(iter_run_source_extraction_listeners()) >= 1

            # 2) 群消息入库 -> 自动同事务入队 space(S) 无感提炼任务
            with tenant_scope(1):
                async with m.sessions() as db:
                    owner_user = await db.get(Admin, OWNER)
                    assert owner_user is not None
                    created = await post_space_message(
                        db,
                        SPACE_1,
                        owner_user,
                        SpaceMessageCreateIn(content="以后华东区月度对账统一按含税金额口径结算"),
                        idempotency_key=f"idem-{uuid4().hex}",
                    )
            space_msg_id = created.message.id

            with tenant_scope(1):
                async with m.sessions() as db:
                    jobs = list((await db.scalars(select(MemoryJob).where(MemoryJob.kind == MemoryJobKind.EXTRACT.value))).all())
                    assert any(
                        any(src.get("source_id") == space_msg_id for src in (job.payload or {}).get("sources", []))
                        for job in jobs
                    )
                    # 验证 space_message 解析器通过 load_space_messages_by_ids 返回有效人类消息
                    resolved_space_snips = await load_space_message_sources(db, [{"source_type": "space_message", "source_id": space_msg_id}])
                    assert len(resolved_space_snips) == 1
                    assert "含税金额口径结算" in resolved_space_snips[0].text

            # 3) 后台排空提炼任务 -> space(S) 产生 pending_review 建议
            await drain_memory_jobs(m.deps)
            with tenant_scope(1):
                async with m.sessions() as db:
                    proposal = await db.scalar(select(MemoryItem).where(MemoryItem.subject == "华东验收口径"))
                    assert proposal is not None
                    assert proposal.state == MemoryItemState.PENDING_REVIEW.value
                    proposal_id = int(proposal.id)
                    proposal_rev = int(proposal.revision)

                # 群管理员审核通过 -> ACTIVE 并排空索引任务
                async with m.sessions() as db:
                    reviewed = await review_memory_proposal(
                        db,
                        MemoryActor(tenant_id=1, user_id=OWNER),
                        proposal_id,
                        proposal_rev,
                        MemoryReviewIn(decision=MemoryReviewDecision.APPROVE),
                    )
                    assert reviewed.state == MemoryItemState.ACTIVE
            await drain_memory_jobs(m.deps)

            # 4) 验证 WireRequestEnricher 对空间运行与只读子代理出站副本注入，且绝不污染原始 messages
            space_run_id = await m.make_run(space_id=SPACE_1, agent_id=None)
            child_run_id = await m.make_run(parent_run_id=space_run_id, space_id=SPACE_1, agent_id=101)
            with tenant_scope(1):
                async with m.sessions() as db:
                    space_run = await db.get(AgentRun, space_run_id)
                    child_run = await db.get(AgentRun, child_run_id)
                    assert space_run is not None and child_run is not None

            original_msgs = [ModelRequest(parts=[UserPromptPart(content="华东区月度对账口径是什么")])]
            enricher = get_memory_wire_request_enricher()
            enriched_space = await enricher(space_run, original_msgs, context_window=32_768)
            enriched_child = await enricher(child_run, original_msgs, context_window=32_768)

            assert len(original_msgs) == 1  # 原消息列表绝不被污染
            assert len(enriched_space) == 2 and enriched_space[-1] is original_msgs[-1]
            assert len(enriched_child) == 2 and enriched_child[-1] is original_msgs[-1]
            injected_part = enriched_space[0].parts[0]
            assert isinstance(injected_part, UserPromptPart) and isinstance(injected_part.content, str)
            assert "含税金额口径结算" in injected_part.content

            # 5) 撤回群消息 -> 级联失效证据、触发索引清理，且召回与出站增强器立刻不再返回该记忆
            with tenant_scope(1):
                async with m.sessions() as db:
                    await withdraw_space_message(db, SPACE_1, space_msg_id, OWNER)

            with tenant_scope(1):
                async with m.sessions() as db:
                    ev_states = list((await db.scalars(select(MemoryEvidence.source_state).where(MemoryEvidence.source_id == space_msg_id))).all())
                    assert ev_states and all(st == MemorySourceState.WITHDRAWN.value for st in ev_states)
                    # 已撤回消息不再被 space_message 解析器返回
                    assert await load_space_message_sources(db, [{"source_type": "space_message", "source_id": space_msg_id}]) == []

            recalled_after = await recall_for_run(m.deps, space_run_id, tenant_id=1, query="华东区月度对账口径", context_window=32_768)
            assert recalled_after.items == ()
            reused_after = await enricher(space_run, original_msgs, context_window=32_768)
            assert reused_after == original_msgs

            # 6) 验证 RunSourceExtractionListener 与 session_message 解析器覆盖用户输入、/steer 与 AskUser
            personal_run_id = await m.make_run(agent_id=None, session_id=str(uuid4()))
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    p_run = await db.get(AgentRun, personal_run_id)
                    assert p_run is not None
                    u_msg = AgentRunMessage(run_id=personal_run_id, owner_id=OWNER, role=MessageRole.USER.value, content="以后周报先列风险项")
                    steer_uuid = str(uuid4())
                    steer_ev = AgentRunEvent(
                        run_id=personal_run_id,
                        sequence=1,
                        event_type=RunEventType.USER_STEERING.value,
                        state=RunState.RUNNING,
                        content="补充要求：金额保留两位小数",
                        details={"version": 1, "steering_id": steer_uuid},
                    )
                    ask_intr = RunInterrupt(
                        id=str(uuid4()),
                        run_id=personal_run_id,
                        owner_id=OWNER,
                        checkpoint_id="cp-ask-1",
                        kind=InterruptKind.USER_QUESTION.value,
                        payload={"question": "输出语言？"},
                        resolution={"text": "全部使用简体中文输出"},
                        state=InterruptState.RESOLVED.value,
                    )
                    db.add_all([u_msg, steer_ev, ask_intr])
                    await db.flush()

                    # 以 harness/engine.py & harness/loop.py 强类型 RunSourceRecord 真实发射形态入队（含兼容映射形态）
                    for listener in iter_run_source_extraction_listeners():
                        await listener(
                            db,
                            p_run,
                            [
                                RunSourceRecord(source_type="user_prompt", source_id=str(u_msg.id), run_id=personal_run_id),
                                RunSourceRecord(source_type="user_steering", source_id=steer_uuid, run_id=personal_run_id),
                                RunSourceRecord(source_type="ask_user_answer", source_id=ask_intr.id, run_id=personal_run_id),
                            ],
                        )
                    await db.flush()
                    extract_job = await db.scalar(
                        select(MemoryJob)
                        .where(MemoryJob.kind == MemoryJobKind.EXTRACT.value, MemoryJob.tenant_id == 1)
                        .order_by(MemoryJob.id.desc())
                        .limit(1)
                    )
                    assert extract_job is not None
                    queued_sources = list((extract_job.payload or {}).get("sources") or ())
                    queued_pairs = {(str(s.get("source_type")), str(s.get("source_id"))) for s in queued_sources}
                    assert (MemorySourceType.RUN_MESSAGE.value, str(u_msg.id)) in queued_pairs
                    assert (MemorySourceType.RUN_STEERING.value, str(steer_ev.id)) in queued_pairs
                    assert (MemorySourceType.ASK_USER_ANSWER.value, str(ask_intr.id)) in queued_pairs
                    assert all(not str(s.get("source_id")).startswith(("event:", "interrupt:")) for s in queued_sources)

                    snips = await load_session_message_sources(db, queued_sources)
                    joined_snips = "\n".join(s.text for s in snips)
                    assert "以后周报先列风险项" in joined_snips
                    assert "金额保留两位小数" in joined_snips
                    assert "全部使用简体中文输出" in joined_snips

            # 7) 验证空间归档与项目归档监听器立即停用对应 MemoryScope 可见性
            await m.seed_item(ScopeKey.project(PROJECT_1), "项目一规范：必须附带单测")
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    await notify_space_lifecycle(db, tenant_id=1, space_id=SPACE_1, event="archived")
                async with m.sessions() as db:
                    proj = await db.get(Project, PROJECT_1)
                    assert proj is not None
                    await update_project(db, PROJECT_1, ProjectUpdateIn(archived=True), OWNER, expected_version=proj.version)
                async with m.sessions() as db:
                    space_scope = await db.scalar(
                        select(MemoryScope).where(MemoryScope.kind == MemoryScopeKind.SPACE.value, MemoryScope.subject_key == SPACE_1)
                    )
                    proj_scope = await db.scalar(
                        select(MemoryScope).where(MemoryScope.kind == MemoryScopeKind.PROJECT.value, MemoryScope.subject_key == PROJECT_1)
                    )
                    assert space_scope is not None and space_scope.archived is True
                    assert proj_scope is not None and proj_scope.archived is True

            # 8) 验证 disabled 关闭时对称注销出站增强器与监听器
            disabled_deps = replace(m.deps, settings=replace(m.deps.settings, enabled=False))
            register_memory_plugins(disabled_deps)
            assert get_memory_wire_request_enricher() not in iter_wire_request_enrichers()
            assert len(iter_run_source_extraction_listeners()) == 0
        finally:
            if prev_runtime is not None:
                register_memory_plugins(prev_runtime)
            else:
                register_memory_plugins(m.deps)
