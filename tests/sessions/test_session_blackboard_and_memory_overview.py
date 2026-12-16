# -*- coding: utf-8 -*-
"""验证分类记忆总览、会话/项目/空间协作黑板、SSE y-point.blackboard 去重推送、DAG 任务清单与个人会话摘要契约。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import update

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import UserRole
from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemoryKind, MemorySourceType
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunExecutionMode,
    RunExecutionPhase,
    RunState,
    RunTriggerSource,
)
from app.core.enums.space import SpaceFileSource
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.memory import MemoryItem
from app.models.project import ProjectFile
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt
from app.models.space import CollabFile
from app.schemas.blackboard import (
    BlackboardRelatedTopicOut,
    BlackboardSharedFileOut,
    BlackboardSignalItemOut,
    BlackboardSnapshotOut,
    BlackboardTaskItemOut,
    build_topic_digest_payload,
    classify_blackboard_task_status,
    compute_blackboard_fingerprint,
    format_blackboard_file_line,
    normalize_topic_digest,
    render_blackboard_files_markdown,
    render_blackboard_prompt_markdown,
    render_blackboard_signals_markdown,
    render_blackboard_tasks_markdown,
    render_blackboard_topics_markdown,
    safe_interrupt_kind,
)
from app.schemas.run import RunOut
from app.schemas.task_list import TaskListSnapshotOut, prepare_inherited_task_list
from app.services.memory.service import EvidenceRef, MemoryWriteCommand, ScopeKey, get_or_create_scope, write_memory
from app.services.runs.events import append_ag_ui_events
from app.services.runs.hooks import (
    iter_run_blackboard_providers,
    iter_run_context_providers,
    register_run_blackboard_provider,
    unregister_run_blackboard_provider,
)
from app.services.runs.lifecycle import (
    claim_run,
    complete_run,
    create_run,
    record_run_usage,
    transition_run_state,
)
from app.services.runs.streaming.bus import notify_run_event
from app.services.runs.streaming.sse import (
    bump_blackboard_revision,
    get_blackboard_revision,
    register_blackboard_revision_hooks,
    unregister_blackboard_revision_hooks,
)
from app.services.sessions.blackboard import register_session_blackboard_plugin
from app.services.sessions.delegation import (
    make_delegation_tool,
    on_delegation_run_state_changed,
    register_delegation_plugins,
)
from app.services.sessions.inbox import (
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_CONSUMED,
    enqueue_session_inbox_event,
)
from app.services.sessions.service import create_space_topic_session, register_session_plugins, update_session_reply_digest
from app.services.sessions.subagent_tools import extract_json_value, render_map_item_instruction, validate_against_schema
from app.services.spaces.hooks import SPACE_PLUGIN_NAME, register_space_plugins
from app.services.tools.registry import ToolContext
from tests.support.v2 import TestUserSpec, v2_test_env


def _parse_sse_blocks(raw_text: str) -> list[dict[str, object]]:
    events: list[dict[str, object]] = []
    for block in raw_text.split("\n\n"):
        lines = [line for line in block.splitlines() if line and not line.startswith(":")]
        if not lines:
            continue
        event_id: str | None = None
        event_name = "message"
        data_lines: list[str] = []
        for line in lines:
            if line.startswith("id:"):
                event_id = line[3:].strip()
            elif line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())
        if not data_lines:
            continue
        payload = json.loads("\n".join(data_lines))
        events.append({"id": event_id, "event": event_name, "data": payload})
    return events


@pytest.mark.anyio
async def test_memory_overview_four_dimensions_sorting_and_space_permissions(tmp_path: Path) -> None:
    """验证 GET /api/v2/memories/overview 跨四维聚合、非零项排前、隐藏归档与空间非管理员不暴露待审计数。"""
    users = (
        TestUserSpec(id=1, username="owner", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="member", role=UserRole.USER),
    )
    async with v2_test_env(tmp_path, db_name="mem_overview.db", users=users, seed_default_model=True, seed_default_agent=True) as env:
        # 创建两个未归档项目和一个归档项目
        p_busy = (await env.client.post("/api/v2/projects", json={"name": "重点研发项目"}, headers=env.auth("owner"))).json()
        p_empty = (await env.client.post("/api/v2/projects", json={"name": "AA空项目"}, headers=env.auth("owner"))).json()
        p_arch = (await env.client.post("/api/v2/projects", json={"name": "已归档项目"}, headers=env.auth("owner"))).json()
        arch_resp = await env.client.post(
            f"/api/v2/projects/{p_arch['id']}/update",
            json={"archived": True},
            headers={**env.auth("owner"), "If-Match": str(p_arch["version"])},
        )
        assert arch_resp.status_code == 200

        # 创建一个未归档空间并邀请 member，再创建一个归档空间
        sp_active = (await env.client.post("/api/v2/spaces", json={"title": "跨部门协作群"}, headers=env.auth("owner"))).json()
        add_m = await env.client.post(
            f"/api/v2/spaces/{sp_active['id']}/members",
            json={"user_ids": [2]},
            headers=env.auth("owner"),
        )
        assert add_m.status_code == 201

        sp_arch = (await env.client.post("/api/v2/spaces", json={"title": "历史归档群"}, headers=env.auth("owner"))).json()
        sp_arch_upd = await env.client.post(
            f"/api/v2/spaces/{sp_arch['id']}/update",
            json={"archived": True},
            headers={**env.auth("owner"), "If-Match": str(sp_arch["version"])},
        )
        assert sp_arch_upd.status_code == 200

        # 建一个专职 Agent，并向四个维度写入 active / pending_review / pinned 记忆
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                specialist = AgentConfig(
                    owner_id=1,
                    name="法务专家",
                    description="合同风控",
                    default_model_id=1,
                    enabled=True,
                    is_system_default=False,
                    status=1,
                    is_deleted=0,
                )
                db.add(specialist)
                await db.flush()
                specialist_id = int(specialist.id)

                personal_scope = await get_or_create_scope(db, 1, ScopeKey.personal(1), owner_user_id=1)
                agent_scope = await get_or_create_scope(db, 1, ScopeKey.agent(1, specialist_id), owner_user_id=1)
                proj_scope = await get_or_create_scope(db, 1, ScopeKey.project(p_busy["id"]), owner_user_id=1)
                proj_agent_scope = await get_or_create_scope(db, 1, ScopeKey.project_agent(p_busy["id"], specialist_id), owner_user_id=1)
                space_scope = await get_or_create_scope(db, 1, ScopeKey.space(sp_active["id"]), owner_user_id=None)

                await write_memory(
                    db,
                    personal_scope,
                    MemoryWriteCommand(kind=MemoryKind.PREFERENCE.value, subject="周报", content="先列风险再列进展", pinned=True),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    agent_scope,
                    MemoryWriteCommand(kind=MemoryKind.EXPERIENCE.value, subject="条款", content="优先核查违约金上限"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=specialist_id,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    proj_scope,
                    MemoryWriteCommand(kind=MemoryKind.DECISION.value, subject="排期", content="Q4 锁定 12 月 20 日封板", pinned=True),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    proj_agent_scope,
                    MemoryWriteCommand(kind=MemoryKind.FACT.value, subject="法务联系人", content="华东法务对接人为陈律"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=specialist_id,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                await write_memory(
                    db,
                    space_scope,
                    MemoryWriteCommand(kind=MemoryKind.FACT.value, subject="例会时间", content="每周三上午 10 点同步进展"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:1"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                # 在群里新增一条待审建议
                db.add(
                    MemoryItem(
                        tenant_id=1,
                        scope_id=space_scope.id,
                        kind=MemoryKind.DECISION.value,
                        subject="发布策略",
                        content="采用灰度发布 10%",
                        revision=1,
                        state=MemoryItemState.PENDING_REVIEW.value,
                        pinned=False,
                        origin=MemoryItemOrigin.EXTRACTOR.value,
                        created_by_user_id=2,
                        status=1,
                        is_deleted=0,
                    )
                )

        # 1. 群主/项目所有者视角
        owner_resp = await env.client.get("/api/v2/memories/overview", headers=env.auth("owner"))
        assert owner_resp.status_code == 200
        ov = owner_resp.json()
        assert ov["total_active"] == 5
        assert ov["total_pending_review"] == 1
        assert ov["total_pinned"] == 2
        assert ov["totals_by_kind"] == {"preference": 1, "fact": 2, "decision": 1, "experience": 1}

        assert ov["personal"]["scope_kind"] == "personal"
        assert ov["personal"]["active_count"] == 1
        assert ov["personal"]["pinned_count"] == 1
        assert len(ov["agents"]) == 1
        assert ov["agents"][0]["label"] == "法务专家"
        assert ov["agents"][0]["active_count"] == 1

        # 项目列表仅含未归档项目，且非零项排在空项目之前（即使空项目按字母序靠前）
        proj_ids = [item["project_id"] for item in ov["projects"]]
        assert p_arch["id"] not in proj_ids
        assert p_busy["id"] in proj_ids and p_empty["id"] in proj_ids
        assert ov["projects"][0]["active_count"] > 0
        assert ov["projects"][-1]["project_id"] == p_empty["id"]
        assert ov["projects"][-1]["active_count"] == 0

        # 空间列表仅含未归档空间，群主可见待审数
        assert [s["space_id"] for s in ov["spaces"]] == [sp_active["id"]]
        assert ov["spaces"][0]["can_manage"] is True
        assert ov["spaces"][0]["active_count"] == 1
        assert ov["spaces"][0]["pending_review_count"] == 1

        # 2. 普通成员视角：不暴露空间 pending_review_count，也不计入 total_pending_review
        member_resp = await env.client.get("/api/v2/memories/overview", headers=env.auth("member"))
        assert member_resp.status_code == 200
        mov = member_resp.json()
        assert mov["personal"]["active_count"] == 0
        assert mov["total_active"] == 1
        assert mov["total_pending_review"] == 0
        assert len(mov["spaces"]) == 1
        assert mov["spaces"][0]["space_id"] == sp_active["id"]
        assert mov["spaces"][0]["can_manage"] is False
        assert mov["spaces"][0]["active_count"] == 1
        assert mov["spaces"][0]["pending_review_count"] == 0


@pytest.mark.anyio
async def test_personal_session_completion_digest_and_blackboard_session_and_project(tmp_path: Path) -> None:
    """验证默认个人会话完成自动更新 topic_digest、默认与项目工作区黑板快照字段完整。"""
    register_session_plugins()
    register_session_blackboard_plugin()
    register_delegation_plugins()

    async with v2_test_env(tmp_path, db_name="session_bb.db", seed_default_model=True, seed_default_agent=True) as env:
        # 1. 创建默认工作区个人会话
        s_personal = (await env.client.post("/api/v2/sessions", json={"title": "个人财务复盘"}, headers=env.auth("admin"))).json()
        sid = s_personal["id"]
        tid = s_personal["thread_id"]

        # 触发个人默认会话主运行完成 + 产出交付物 + 活跃子代理 + 待同步子代理 + 收件箱信号
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                main_run = await create_run(
                    db,
                    1,
                    session_id=sid,
                    thread_id=tid,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="请核对 Q4 华东区账单差异并输出结论",
                    request_key="personal-main-1",
                )
                claimed = await claim_run(db, main_run.id)
                await record_run_usage(
                    db,
                    claimed.id,
                    claimed.lease_token or "",
                    total_tokens_delta=1500,
                    input_tokens_delta=1000,
                    cached_input_tokens_delta=200,
                    output_tokens_delta=400,
                    reasoning_tokens_delta=100,
                )
                # 挂一个交付物到主运行
                art_id = str(uuid4())
                db.add(
                    Artifact(
                        id=art_id,
                        tenant_id=1,
                        owner_id=1,
                        run_id=claimed.id,
                        publication_key="pub-main-1",
                        filename="Q4账单差异汇总.md",
                        media_type="text/markdown",
                        byte_size=2048,
                        sha256="a" * 64,
                        storage_key=f"gen/{art_id}",
                        source=ArtifactOrigin.GENERATED.value,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        state=ArtifactState.READY.value,
                        status=1,
                        is_deleted=0,
                    )
                )
                await db.flush()
                await complete_run(db, claimed.id, claimed.lease_token or "", final_text="已完成 Q4 华东区账单核对，核心差异为折让科目滞后入账。")

        # 1a. 纯 1v1 无协作成员、无收件箱信号的普通对话黑板严格为空（主运行自身交付物与 topic_digest 不凑数）
        pure_bb_resp = await env.client.get(f"/api/v2/sessions/{sid}/blackboard", headers=env.auth("admin"))
        assert pure_bb_resp.status_code == 200
        pure_bb = pure_bb_resp.json()
        assert pure_bb["scope_kind"] == "session"
        assert pure_bb["topic_digest"] is None
        assert pure_bb["active_tasks"] == []
        assert pure_bb["pending_inbox_count"] == 0
        assert pure_bb["pending_signals"] == []
        assert pure_bb["related_topics"] == []
        assert pure_bb["shared_files"] == []
        assert pure_bb["rendered_prompt"] == ""

        # 1b. 写入活跃子代理 + 待同步子代理（含子代理跨线程交付物）+ 收件箱信号
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                # 活跃子代理（正在执行工具）
                active_child = await create_run(
                    db,
                    1,
                    session_id=sid,
                    parent_run_id=claimed.id,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    display_name="抽检发票明细",
                    agent_system_prompt="",
                    model_id=1,
                    input_text="抽检华东区发票明细",
                    request_key="sub-active-1",
                )
                active_child = await claim_run(db, active_child.id)
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == active_child.id)
                    .values(
                        execution_phase=RunExecutionPhase.TOOL_EXECUTING.value,
                        task_list={
                            "version": 1,
                            "revision": 2,
                            "items": [
                                {"id": "1", "title": "加载发票清单", "status": "completed"},
                                {"id": "2", "title": "核对税额差异", "status": "in_progress"},
                            ],
                        },
                    )
                )

                # 待同步的已完成异步子代理（产出跨线程交付物且 finished_at 晚于主运行 create_time）
                done_child = await create_run(
                    db,
                    1,
                    session_id=sid,
                    parent_run_id=claimed.id,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    display_name="核查历史合同",
                    agent_system_prompt="",
                    model_id=1,
                    input_text="核查历史合同",
                    request_key="sub-done-1",
                )
                done_child = await claim_run(db, done_child.id)
                sub_art_id = str(uuid4())
                db.add(
                    Artifact(
                        id=sub_art_id,
                        tenant_id=1,
                        owner_id=1,
                        run_id=done_child.id,
                        publication_key="pub-sub-1",
                        filename="合同核查附件.md",
                        media_type="text/markdown",
                        byte_size=1024,
                        sha256="d" * 64,
                        storage_key=f"gen/{sub_art_id}",
                        source=ArtifactOrigin.GENERATED.value,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        state=ArtifactState.READY.value,
                        status=1,
                        is_deleted=0,
                    )
                )
                await db.flush()
                await complete_run(db, done_child.id, done_child.lease_token or "", final_text="历史合同无异常。")
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == done_child.id)
                    .values(finished_at=shanghai_now(naive=True) + timedelta(seconds=5))
                )

                # 收件箱写入 1 条 pending 信号 + 1 条 consumed 信号
                ev_pending = await enqueue_session_inbox_event(
                    db,
                    session_id=sid,
                    thread_id=tid,
                    owner_id=1,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id=done_child.id,
                    payload={"name": "核查历史合同", "state": "completed", "answer_preview": "历史合同无异常。"},
                )
                assert ev_pending is not None
                ev_consumed = await enqueue_session_inbox_event(
                    db,
                    session_id=sid,
                    thread_id=tid,
                    owner_id=1,
                    source_kind="external_signal",
                    source_run_id="ext-1",
                    payload={"name": "审批回调", "summary": "财务总监已批复"},
                )
                assert ev_consumed is not None
                ev_consumed.state = INBOX_STATE_CONSUMED

        # 验证 SessionOut 与 list_sessions 暴露 last_reply_preview 与 topic_digest
        s_detail = (await env.client.get(f"/api/v2/sessions/{sid}", headers=env.auth("admin"))).json()
        assert "折让科目滞后入账" in (s_detail["last_reply_preview"] or "")
        assert s_detail["topic_digest"]["goal"].startswith("请核对 Q4")
        assert "Q4账单差异汇总.md" in s_detail["topic_digest"]["key_artifacts"]

        s_list = (await env.client.get("/api/v2/sessions", headers=env.auth("admin"))).json()
        matched_item = next(item for item in s_list["items"] if item["id"] == sid)
        assert matched_item["last_reply_preview"] == s_detail["last_reply_preview"]
        assert matched_item["topic_digest"]["key_artifacts"] == ["Q4账单差异汇总.md"]

        # 验证 RunOut 暴露 4 个分项 Token 字段
        run_resp = (await env.client.get(f"/api/v2/runs/{claimed.id}", headers=env.auth("admin"))).json()
        assert run_resp["reported_total_tokens"] == 1500
        assert run_resp["reported_input_tokens"] == 1000
        assert run_resp["reported_cached_input_tokens"] == 200
        assert run_resp["reported_output_tokens"] == 400
        assert run_resp["reported_reasoning_tokens"] == 100

        # 验证默认工作区会话黑板（真同构：无 topic_digest 凑数，仅收录子代理跨线程交付物并带 /input 路径与 rendered_prompt）
        bb_resp = await env.client.get(f"/api/v2/sessions/{sid}/blackboard", headers=env.auth("admin"))
        assert bb_resp.status_code == 200
        bb = bb_resp.json()
        assert bb["scope_kind"] == "session"
        assert bb["session_id"] == sid
        assert bb["fingerprint"]
        assert bb["topic_digest"] is None
        assert bb["pending_inbox_count"] == 1
        assert len(bb["pending_signals"]) == 2
        assert any(sig["state"] == "pending" and "核查历史合同" in sig["summary"] for sig in bb["pending_signals"])
        assert len(bb["shared_files"]) == 1
        assert bb["shared_files"][0]["filename"] == "合同核查附件.md"
        assert bb["shared_files"][0]["sandbox_path"] == "/input/合同核查附件.md"
        assert bb["shared_files"][0]["producer_thread_id"] == done_child.thread_id
        assert "### 在途与待同步任务" in bb["rendered_prompt"]
        assert "### 异步事件信号（待消费 1）" in bb["rendered_prompt"]
        assert "### 共享文件与交付物" in bb["rendered_prompt"]
        assert "/input/合同核查附件.md" in bb["rendered_prompt"]

        tasks_by_id = {t["run_id"]: t for t in bb["active_tasks"]}
        assert active_child.id in tasks_by_id
        assert tasks_by_id[active_child.id]["relation"] == "subagent"
        assert tasks_by_id[active_child.id]["status_label"] == "执行工具中"
        assert "已完成 1/2" in tasks_by_id[active_child.id]["progress_summary"]
        assert tasks_by_id[active_child.id]["pending_sync"] is False
        assert done_child.id in tasks_by_id
        assert tasks_by_id[done_child.id]["pending_sync"] is True

        # 2. 创建项目工作区与两个兄弟会话，验证 project 黑板
        proj = (await env.client.post("/api/v2/projects", json={"name": "Q4研发复盘"}, headers=env.auth("admin"))).json()
        s_p1 = (await env.client.post("/api/v2/sessions", json={"title": "主分析会话", "project_id": proj["id"]}, headers=env.auth("admin"))).json()
        s_p2 = (await env.client.post("/api/v2/sessions", json={"title": "竞品调研话题", "project_id": proj["id"]}, headers=env.auth("admin"))).json()

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                await update_session_reply_digest(
                    db,
                    s_p2["id"],
                    reply_preview="竞品已完成三家核心指标对比",
                    topic_digest={
                        "goal": "调研三家竞品定价",
                        "latest_conclusion": "竞品已完成三家核心指标对比",
                        "key_artifacts": ["competitors.md"],
                        "updated_at": shanghai_now(naive=True).isoformat(),
                    },
                )
                peer_run = await create_run(
                    db,
                    1,
                    session_id=s_p2["id"],
                    thread_id=s_p2["thread_id"],
                    project_id=proj["id"],
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    display_name="竞品深度比对",
                    input_text="继续比对竞品 SLA",
                    request_key="proj-peer-1",
                )
                peer_run = await claim_run(db, peer_run.id)
                await transition_run_state(
                    db,
                    peer_run,
                    RunState.INTERRUPTED,
                    now=shanghai_now(naive=True),
                    active_interrupt_kind=InterruptKind.TOOL_APPROVAL.value,
                )
                db.add(
                    RunInterrupt(
                        id=str(uuid4()),
                        run_id=peer_run.id,
                        owner_id=1,
                        checkpoint_id="ckpt-peer-1",
                        kind=InterruptKind.TOOL_APPROVAL.value,
                        state=InterruptState.PENDING.value,
                        payload={"tool_name": "query_crm"},
                        status=1,
                        is_deleted=0,
                    )
                )
                pf_art_id = str(uuid4())
                db.add(
                    Artifact(
                        id=pf_art_id,
                        tenant_id=1,
                        owner_id=1,
                        filename="项目规范.md",
                        media_type="text/markdown",
                        byte_size=512,
                        sha256="b" * 64,
                        storage_key=f"proj/{pf_art_id}",
                        source=ArtifactOrigin.UPLOAD.value,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        state=ArtifactState.READY.value,
                        status=1,
                        is_deleted=0,
                    )
                )
                db.add(
                    ProjectFile(
                        id=str(uuid4()),
                        tenant_id=1,
                        project_id=proj["id"],
                        owner_id=1,
                        artifact_id=pf_art_id,
                        filename="项目规范.md",
                        media_type="text/markdown",
                        byte_size=512,
                        version_no=2,
                        is_latest=True,
                        source_type=WorkspaceFileSource.USER_UPLOAD.value,
                        change_summary="补充了接口 SLA 与验收红线",
                        note="研发部统一标准",
                        position=0,
                        status=1,
                        is_deleted=0,
                    )
                )

        pbb_resp = await env.client.get(f"/api/v2/sessions/{s_p1['id']}/blackboard", headers=env.auth("admin"))
        assert pbb_resp.status_code == 200
        pbb = pbb_resp.json()
        assert pbb["scope_kind"] == "project"
        assert pbb["project_id"] == proj["id"]
        assert pbb["project_name"] == "Q4研发复盘"
        assert pbb["topic_digest"] is None
        assert any(t["relation"] == "peer_project" and t["status_kind"] == "waiting_human" and t["status_label"] == "等待人工确认" for t in pbb["active_tasks"])
        assert len(pbb["related_topics"]) == 1
        assert pbb["related_topics"][0]["session_id"] == s_p2["id"]
        assert pbb["related_topics"][0]["busy_state"] == "waiting_human"
        assert pbb["related_topics"][0]["goal"] == "调研三家竞品定价"
        assert "三家核心指标对比" in pbb["related_topics"][0]["latest_conclusion"]
        assert len(pbb["shared_files"]) == 1
        assert pbb["shared_files"][0]["filename"] == "项目规范.md"
        assert pbb["shared_files"][0]["sandbox_path"] == "/input/项目规范.md"
        assert pbb["shared_files"][0]["version_no"] == 2
        assert pbb["shared_files"][0]["change_summary"] == "补充了接口 SLA 与验收红线"
        assert pbb["shared_files"][0]["note"] == "研发部统一标准"
        assert pbb["rendered_prompt"]

        # 验证项目 RunContextProvider 注入的 project_blackboard 与 project_files 与 rendered_prompt 严格逐字同源
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                p1_run = await create_run(
                    db,
                    1,
                    session_id=s_p1["id"],
                    thread_id=s_p1["thread_id"],
                    project_id=proj["id"],
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="汇总当前项目进展与规范",
                    request_key="proj-main-check-1",
                )
        async with env.sessions() as db:
            p1_run_db = await db.get(AgentRun, p1_run.id)
            model_db = await db.get(ModelCatalog, 1)
            assert p1_run_db is not None and model_db is not None
            proj_docs = {
                doc.source: doc.content
                for provider in iter_run_context_providers()
                for contrib in await provider(db, p1_run_db, catalog_model=model_db, resume=False)
                for doc in contrib.documents
            }
            assert "project_blackboard" in proj_docs
            assert "project_files" in proj_docs
            assert proj_docs["project_blackboard"] in pbb["rendered_prompt"]
            assert proj_docs["project_files"] in pbb["rendered_prompt"]
            assert '目标="调研三家竞品定价"' in proj_docs["project_blackboard"]
            assert "/input/项目规范.md" in proj_docs["project_files"]
            assert "备注=研发部统一标准" in proj_docs["project_files"]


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


@pytest.mark.anyio
async def test_sse_blackboard_push_dedupe_and_ag_ui_sequence_continuity(tmp_path: Path) -> None:
    """验证主运行 SSE 推送 y-point.blackboard、按 fingerprint 去重且严格不破坏 AG-UI 帧序号连续性。"""
    register_session_plugins()
    register_session_blackboard_plugin()

    async with v2_test_env(tmp_path, db_name="sse_bb.db", seed_default_model=True, seed_default_agent=True) as env:
        sess = (await env.client.post("/api/v2/sessions", json={"title": "SSE 黑板推流测试"}, headers=env.auth("admin"))).json()
        sid = sess["id"]
        tid = sess["thread_id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run = await create_run(
                    db,
                    1,
                    session_id=sid,
                    thread_id=tid,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="执行流式任务",
                    request_key="sse-bb-run-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                lease = claimed.lease_token or ""
                await append_ag_ui_events(
                    db,
                    run_id,
                    lease,
                    [
                        {"type": "RUN_STARTED", "threadId": tid, "runId": run_id},
                        {"type": "TEXT_MESSAGE_START", "messageId": "m1", "role": "assistant"},
                    ],
                )

        async def _drive_updates() -> None:
            await asyncio.sleep(0.15)
            # 触发一次无黑板变化的通知（验证 fingerprint 去重不重发 y-point.blackboard）
            await notify_run_event(run_id, 2, redis_enabled=False)
            await asyncio.sleep(0.15)
            # 写入一条新的收件箱信号并完成主运行（触发黑板 fingerprint 变化 + 终态退出流）
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await enqueue_session_inbox_event(
                        db,
                        session_id=sid,
                        thread_id=tid,
                        owner_id=1,
                        source_kind="external_signal",
                        source_run_id="sig-sse-1",
                        payload={"name": "外部推送", "summary": "黑板状态已刷新"},
                    )
                    await append_ag_ui_events(
                        db,
                        run_id,
                        lease,
                        [
                            {"type": "TEXT_MESSAGE_CONTENT", "messageId": "m1", "delta": "流式任务已完成。"},
                            {"type": "TEXT_MESSAGE_END", "messageId": "m1"},
                        ],
                    )
                    await complete_run(db, run_id, lease, final_text="流式任务已完成。")
            await notify_run_event(run_id, 5, redis_enabled=False, terminal=True)

        driver = asyncio.create_task(_drive_updates())
        try:
            resp = await env.client.get(f"/api/v2/runs/{run_id}/stream", headers=env.auth("admin"))
        finally:
            await driver

        assert resp.status_code == 200
        blocks = _parse_sse_blocks(resp.text)

        ag_ui_ids = [str(item["id"]) for item in blocks if item["event"] == "message" and item["id"] is not None]
        assert len(ag_ui_ids) >= 4
        assert ag_ui_ids == [f"{run_id}:{idx}" for idx in range(1, len(ag_ui_ids) + 1)]

        bb_events = [item for item in blocks if item["event"] == "y-point.blackboard"]
        assert len(bb_events) == 2
        assert all(ev["id"] is None for ev in bb_events)
        first_bb = bb_events[0]["data"]
        second_bb = bb_events[1]["data"]
        assert isinstance(first_bb, dict) and isinstance(second_bb, dict)
        assert first_bb["fingerprint"] != second_bb["fingerprint"]
        assert first_bb["topic_digest"] is None
        assert first_bb["rendered_prompt"] == ""
        assert first_bb["pending_inbox_count"] == 0
        assert second_bb["pending_inbox_count"] == 1
        assert second_bb["topic_digest"] is None
        assert "黑板状态已刷新" in second_bb["rendered_prompt"]


@pytest.mark.anyio
async def test_task_list_dag_fields_inheritance_and_delegation_binding(tmp_path: Path) -> None:
    """验证 TaskListItemOut DAG 字段透传、跨轮继承保留与 delegate_to_agent/子运行交付物回流绑定。"""
    register_delegation_plugins()

    # 1. 纯函数验证 DAG 字段校验与跨轮继承保留
    raw_snapshot = {
        "version": 1,
        "revision": 3,
        "items": [
            {
                "id": "1",
                "title": "收集资料",
                "status": "completed",
                "parent_id": None,
                "depends_on": [],
                "assigned_run_ids": ["run-a"],
                "deliverable_artifact_ids": ["art-a"],
            },
            {
                "id": "2",
                "title": "合同违约金审查",
                "status": "in_progress",
                "parent_id": "1",
                "depends_on": ["1"],
                "assigned_run_ids": ["run-b"],
                "deliverable_artifact_ids": ["art-b"],
            },
        ],
    }
    dto = TaskListSnapshotOut.model_validate(raw_snapshot)
    assert dto.items[1].parent_id == "1"
    assert dto.items[1].depends_on == ["1"]
    assert dto.items[1].assigned_run_ids == ["run-b"]
    assert dto.items[1].deliverable_artifact_ids == ["art-b"]

    inherited = prepare_inherited_task_list(raw_snapshot, RunState.FAILED)
    assert inherited is not None
    assert inherited["items"][1]["parent_id"] == "1"
    assert inherited["items"][1]["depends_on"] == ["1"]
    assert inherited["items"][1]["assigned_run_ids"] == ["run-b"]
    assert inherited["items"][1]["deliverable_artifact_ids"] == ["art-b"]

    # 2. 真实 delegate_to_agent 绑定 assigned_run_ids + 子运行终态回流绑定 deliverable_artifact_ids
    async with v2_test_env(tmp_path, db_name="dag_bind.db", seed_default_model=True, seed_default_agent=True) as env:
        sess = (await env.client.post("/api/v2/sessions", json={"title": "DAG 委派绑定"}, headers=env.auth("admin"))).json()
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                parent = await create_run(
                    db,
                    1,
                    session_id=sess["id"],
                    thread_id=sess["thread_id"],
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="请分步核查合同条款",
                    request_key="dag-parent-1",
                )
                parent = await claim_run(db, parent.id)
                parent_id = parent.id
                parent_lease = parent.lease_token or ""
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == parent_id)
                    .values(
                        task_list={
                            "version": 1,
                            "revision": 1,
                            "items": [
                                {"id": "1", "title": "合同违约金审查", "status": "in_progress", "parent_id": None, "depends_on": []},
                                {"id": "2", "title": "汇总审查结论", "status": "pending", "parent_id": None, "depends_on": ["1"]},
                            ],
                        }
                    )
                )

        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=parent_id,
            owner_id=1,
            lease_token=parent_lease,
            settings=AppSettings(),
        )
        deleg_tool = make_delegation_tool(tool_ctx, allowed_agent_ids=None, allow_ad_hoc=True)
        with tenant_scope(1):
            raw_result = await deleg_tool.function(
                SimpleNamespace(deps=tool_ctx, tool_call_id="call-dag-1"),
                tasks=[
                    {
                        "agent_id": None,
                        "role": "法务助理",
                        "task": "合同违约金审查",
                        "instruction": "请核查合同第 8 条违约金比例上限。",
                    }
                ],
                background=True,
                wait="all",
            )
        parsed = json.loads(raw_result)
        child_run_id = parsed["dispatched"][0]["run_id"]

        # 检查父运行通过 HTTP 返回的 task_list 已写入 assigned_run_ids
        parent_out = (await env.client.get(f"/api/v2/runs/{parent_id}", headers=env.auth("admin"))).json()
        step1 = parent_out["task_list"]["items"][0]
        assert child_run_id in step1["assigned_run_ids"]

        # 子运行完成并产出交付物，触发 on_delegation_run_state_changed 回流 deliverable_artifact_ids
        child_art_id = str(uuid4())
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                child = await claim_run(db, child_run_id)
                db.add(
                    Artifact(
                        id=child_art_id,
                        tenant_id=1,
                        owner_id=1,
                        run_id=child.id,
                        publication_key="child-pub-1",
                        filename="违约金核查报告.md",
                        media_type="text/markdown",
                        byte_size=1024,
                        sha256="c" * 64,
                        storage_key=f"gen/{child_art_id}",
                        source=ArtifactOrigin.GENERATED.value,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        state=ArtifactState.READY.value,
                        status=1,
                        is_deleted=0,
                    )
                )
                await db.flush()
                done_child = await complete_run(db, child.id, child.lease_token or "", final_text="违约金核查已完成。")
                await on_delegation_run_state_changed(db, done_child, RunState.COMPLETED, shanghai_now(naive=True))

        parent_out_after = (await env.client.get(f"/api/v2/runs/{parent_id}", headers=env.auth("admin"))).json()
        step1_after = parent_out_after["task_list"]["items"][0]
        assert child_run_id in step1_after["assigned_run_ids"]
        assert child_art_id in step1_after["deliverable_artifact_ids"]

        # RunOut.from_run 对缺少分项 Token 属性的对象安全回退 0
        stub = type(
            "StubRun",
            (),
            {
                "id": "r-stub",
                "model_id": 1,
                "agent_id": 1,
                "session_id": None,
                "space_id": None,
                "triggered_by_user_id": None,
                "credential_actor_id": None,
                "trigger_message_seq": None,
                "handoff_from_run_id": None,
                "handoff_reason": None,
                "parent_run_id": None,
                "display_name": None,
                "trigger_source": "user",
                "execution_mode": "sync",
                "agent_config_version": 1,
                "agent_thinking_mode": "auto",
                "agent_builtin_capabilities": [],
                "workspace_mode": "shared",
                "model_timeout_seconds": 60,
                "tool_timeout_seconds": 30,
                "max_queue_wait_seconds": 300,
                "queue_expires_at": None,
                "model_call_count": 1,
                "reported_total_tokens": 100,
                "require_mcp_approval": False,
                "tool_call_count": 0,
                "thread_id": "t-stub",
                "state": RunState.COMPLETED,
                "execution_phase": "terminal",
                "active_interrupt_kind": None,
                "version": 1,
                "task_list": None,
                "failure_code": None,
                "create_time": shanghai_now(naive=True),
                "update_time": shanghai_now(naive=True),
            },
        )()
        stub_out = RunOut.from_run(stub, 0)
        assert (
            stub_out.reported_input_tokens,
            stub_out.reported_cached_input_tokens,
            stub_out.reported_output_tokens,
            stub_out.reported_reasoning_tokens,
        ) == (0, 0, 0, 0)


@pytest.mark.anyio
async def test_sse_blackboard_idle_revision_short_circuit_and_space_provider_unregistered(tmp_path: Path) -> None:
    """验证空间黑板 SSE 提供者已彻底注销，且个人/项目 SSE 在空闲 tick 下通过修订号短路零查库。"""
    register_space_plugins()
    register_session_plugins()
    register_session_blackboard_plugin()

    # 1. 确认 _space_run_blackboard_provider 不再注册（群空间由 space_events 驱动）
    provider_names = [getattr(fn, "__name__", "") for fn in iter_run_blackboard_providers()]
    assert "_space_run_blackboard_provider" not in provider_names
    assert SPACE_PLUGIN_NAME not in provider_names

    # 2. 确认外部修订号钩子可热插拔注册与回退
    remote_rev: dict[str, int] = {"val": 10}

    async def _get_rev(session_id: str, project_id: str | None) -> int:
        del session_id, project_id
        return remote_rev["val"]

    async def _bump_rev(session_id: str, project_id: str | None) -> int:
        del session_id, project_id
        remote_rev["val"] += 1
        return remote_rev["val"]

    register_blackboard_revision_hooks(getter=_get_rev, bumper=_bump_rev)
    try:
        r0 = await get_blackboard_revision(session_id="s-hook-test")
        assert r0 >= 10
        await bump_blackboard_revision(session_id="s-hook-test")
        r1 = await get_blackboard_revision(session_id="s-hook-test")
        assert r1 > r0
    finally:
        unregister_blackboard_revision_hooks()

    # 3. 验证 SSE 在无活动/无修订变化时跳过 bb_provider，修订号变更后立即触发刷新
    async with v2_test_env(tmp_path, db_name="sse_bb_short_circuit.db", seed_default_model=True, seed_default_agent=True) as env:
        sess = (await env.client.post("/api/v2/sessions", json={"title": "SSE 修订短路测试"}, headers=env.auth("admin"))).json()
        sid = sess["id"]
        tid = sess["thread_id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run = await create_run(
                    db,
                    1,
                    session_id=sid,
                    thread_id=tid,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=2048,
                    model_id=1,
                    input_text="测试空闲短路",
                    request_key="sse-short-circuit-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                lease = claimed.lease_token or ""

        call_counter = {"count": 0}
        orig_providers = list(iter_run_blackboard_providers())
        unregister_run_blackboard_provider("sessions")

        async def _counting_provider(db, run_obj, actor_id: int) -> dict[str, object] | None:
            del db, actor_id
            if run_obj.id != run_id:
                return None
            call_counter["count"] += 1
            return {
                "scope_kind": "session",
                "session_id": sid,
                "fingerprint": f"fp-{call_counter['count']}",
                "updated_at": shanghai_now(naive=True).isoformat(),
            }

        register_run_blackboard_provider("sessions", _counting_provider)
        try:
            async def _drive() -> None:
                await asyncio.sleep(0.15)
                # 连续触发两次无实际变化的运行通知：不应重复触发 _counting_provider
                await notify_run_event(run_id, 0, redis_enabled=False)
                await asyncio.sleep(0.1)
                await notify_run_event(run_id, 0, redis_enabled=False)
                await asyncio.sleep(0.1)
                assert call_counter["count"] == 1
                # 递增修订号 + 通知：触发第 2 次查询并推送新指纹
                await bump_blackboard_revision(session_id=sid)
                await notify_run_event(run_id, 0, redis_enabled=False)
                await asyncio.sleep(0.15)
                assert call_counter["count"] == 2
                async with env.sessions.begin() as db:
                    with tenant_scope(1):
                        await complete_run(db, run_id, lease, final_text="完成")
                await notify_run_event(run_id, 1, redis_enabled=False, terminal=True)

            driver = asyncio.create_task(_drive())
            try:
                resp = await env.client.get(f"/api/v2/runs/{run_id}/stream", headers=env.auth("admin"))
            finally:
                await driver
            assert resp.status_code == 200
            blocks = _parse_sse_blocks(resp.text)
            bb_events = [b for b in blocks if b["event"] == "y-point.blackboard"]
            assert len(bb_events) >= 2
        finally:
            unregister_run_blackboard_provider("sessions")
            for idx, prov in enumerate(orig_providers):
                register_run_blackboard_provider("sessions" if idx == 0 else f"restored_{idx}", prov)


def test_blackboard_schema_ssot_helpers_and_subagent_tools_split() -> None:
    """验证 app/schemas/blackboard.py 纯函数 SSOT 与 subagent_tools.py 拆分后批处理校验无回归。"""
    assert safe_interrupt_kind("tool_approval") == InterruptKind.TOOL_APPROVAL
    assert safe_interrupt_kind("unknown_kind") is None
    assert classify_blackboard_task_status(RunState.INTERRUPTED, None, InterruptKind.DELEGATION) == (
        "coordinating_subagents",
        "协同子任务中",
    )
    assert classify_blackboard_task_status(RunState.INTERRUPTED, None, InterruptKind.TIMER) == (
        "sleeping",
        "休眠等待唤醒",
    )
    now = shanghai_now(naive=True)
    digest_payload = build_topic_digest_payload(
        goal="  统一黑板  SSOT  ",
        latest_conclusion="已完成 5 套组装收敛",
        key_artifacts=["report.md", "report.md"],
        updated_at=now,
    )
    assert digest_payload["goal"] == "统一黑板 SSOT"
    assert digest_payload["key_artifacts"] == ["report.md"]
    digest = normalize_topic_digest(digest_payload)
    assert digest is not None and digest.latest_conclusion == "已完成 5 套组装收敛"

    empty_snap = BlackboardSnapshotOut(
        scope_kind="project",
        session_id="s-1",
        project_id="p-1",
        project_name="核心研发",
        fingerprint="abc123",
        updated_at=now,
        topic_digest=digest,
    )
    assert render_blackboard_prompt_markdown(empty_snap) == ""

    task_item = BlackboardTaskItemOut(
        run_id="run-1",
        session_id="s-2",
        thread_id="t-2",
        relation="peer_project",
        actor_name="研发专家",
        title="核对指标",
        state=RunState.RUNNING,
        status_kind="running",
        status_label="思考生成中",
        progress_summary="已完成 1/2",
        updated_at=now,
    )
    signal_item = BlackboardSignalItemOut(
        id="sig-1",
        source_kind="subagent_terminal",
        state="pending",
        summary="[后台子代理终态] 核对完成",
        created_at=now,
    )
    topic_item = BlackboardRelatedTopicOut(
        session_id="s-2",
        title="竞品复盘",
        actor_name="研发专家",
        busy_state="running",
        status_label="思考生成中",
        goal="对比三家 SLA",
        latest_conclusion="已完成初版表格",
        progress_summary="已完成 1/2",
        updated_at=now,
    )
    file_item = BlackboardSharedFileOut(
        artifact_id="art-1",
        filename="report.md",
        sandbox_path="/input/report.md",
        version_no=2,
        producer_name="研发专家",
        media_type="text/markdown",
        byte_size=2048,
        change_summary="补充华南区拆解",
        note="核定口径",
        updated_at=now,
    )
    snap = BlackboardSnapshotOut(
        scope_kind="project",
        session_id="s-1",
        project_id="p-1",
        project_name="核心研发",
        fingerprint="abc123",
        updated_at=now,
        active_tasks=[task_item],
        pending_inbox_count=1,
        pending_signals=[signal_item],
        related_topics=[topic_item],
        shared_files=[file_item],
    )
    md = render_blackboard_prompt_markdown(snap)
    assert "项目工作区协作黑板（核心研发）" in md
    assert render_blackboard_tasks_markdown([task_item]) in md
    assert render_blackboard_signals_markdown([signal_item], pending_count=1) in md
    assert render_blackboard_topics_markdown([topic_item]) in md
    assert render_blackboard_files_markdown([file_item]) in md
    assert format_blackboard_file_line(file_item) == (
        "- /input/report.md | 文件名=report.md | 版本=v2 | 来源=研发专家 | 类型=text/markdown"
        " | 大小=2048 B | artifact_id=art-1 | 摘要=补充华南区拆解 | 备注=核定口径"
    )
    assert compute_blackboard_fingerprint(snap) == compute_blackboard_fingerprint(snap.model_copy(update={"rendered_prompt": md}))

    val, err = extract_json_value('```json\n{"score": 95}\n```')
    assert err is None and val == {"score": 95}
    ok, v_err = validate_against_schema(val, {"type": "object", "required": ["score"], "properties": {"score": {"type": "integer"}}})
    assert ok is True and v_err is None
    bad_ok, bad_err = validate_against_schema({"score": "oops"}, {"type": "object", "properties": {"score": {"type": "integer"}}})
    assert bad_ok is False and bad_err is not None
    rendered = render_map_item_instruction("审查 {title}", {"title": "合同A"}, 0)
    assert "审查 合同A" in rendered
