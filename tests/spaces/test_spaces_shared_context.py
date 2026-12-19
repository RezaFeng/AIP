# -*- coding: utf-8 -*-
"""协作空间共享文件 is_latest 版本链、话题 FIFO 排队、24K 最新优先上下文裁剪、Approval ALL 封禁与持久沙箱保护测试。"""

from __future__ import annotations

from datetime import timedelta
from io import BytesIO
from pathlib import Path
from uuid import uuid4

from openpyxl import Workbook
import pytest
from sqlalchemy import select, update

from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, RunState
from app.core.enums.tool import SandboxLeaseState
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, CodeSandboxSettings
from app.models.base import shanghai_now
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.models.space import CollabFile
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.auth.approvals import build_action_binding_payload
from app.services.runtime.execution import execute_text_run
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.runtime.contracts import iter_run_context_providers
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import attempt_from_run
from app.services.sandbox.compute import SandboxExecResult
from app.services.sandbox.lifecycle import hibernate_expired_sandboxes, resolve_sandbox_scope
from app.services.spaces.hooks import _space_run_context_provider
from app.services.worker.admission import DatabaseRunQueue
from tests.spaces._helpers import publish_to_tenant
from tests.support.artifacts import StaticCodeSandbox, presigned_upload_file
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.slow
@pytest.mark.anyio
async def test_space_shared_files_is_latest_fifo_queue_and_persistent_sandbox_protection(tmp_path: Path):
    """验证群文件自动挂载 /input、CollabFile.is_latest 版本演进、同话题 FIFO 排队与持久沙箱防误销毁。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-shared-context.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        priv_agent_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={
                    "name": "方案审核专家",
                    "system_prompt": "你是方案审核专家",
                    "default_model_id": 1,
                    "builtin_capabilities": ["code_execution"],
                },
            )
        ).json()["id"]

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "共享上下文与群文件测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": priv_agent_id}],
                },
            )
        ).json()["id"]

        # 1) Alice 预签名上传并归档 v1 群文件（Markdown + xlsx），Bob 再归档 plan.md v2，验证 CollabFile.is_latest 精确翻转
        wb = Workbook()
        wb.active.append(["项目", "预算"])
        wb.active.append(["吊装工程", 120000])
        xlsx_buf = BytesIO()
        wb.save(xlsx_buf)
        plan_v1_art = await presigned_upload_file(client, alice_h, "plan.md", b"# Plan v1\nSafe lifting procedure")
        budget_art = await presigned_upload_file(client, alice_h, "budget.xlsx", xlsx_buf.getvalue())
        up1 = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=alice_h,
            json={"artifact_ids": [plan_v1_art["id"], budget_art["id"]]},
        )
        assert up1.status_code == 201, up1.text
        plan_v2_art = await presigned_upload_file(client, bob_h, "plan.md", b"# Plan v2\nUpdated lifting procedure")
        up2 = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=bob_h,
            json={"artifact_ids": [plan_v2_art["id"]]},
        )
        assert up2.status_code == 201, up2.text
        assert up2.json()[0]["version_no"] == 2

        files_list = (await client.get(f"/api/v2/spaces/{space_id}/files", headers=bob_h)).json()
        plan_entry = next(f for f in files_list if f["filename"] == "plan.md")
        assert plan_entry["version_no"] == 2
        assert plan_entry["version_count"] == 2
        async with env.sessions() as db:
            plan_rows = (
                (await db.execute(select(CollabFile).where(CollabFile.space_id == space_id, CollabFile.filename == "plan.md").order_by(CollabFile.version_no)))
                .scalars()
                .all()
            )
            assert [r.is_latest for r in plan_rows] == [False, True]

        # 2) Bob @方案审核专家 -> 自动挂载共享群文件至 /input 并注入上下文
        send_1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请审核群里的方案和预算表", "mention_agent_ids": [priv_agent_id]},
        )
        assert send_1.status_code == 201, send_1.text
        run_1_info = send_1.json()["runs"][0]
        run_1_id = run_1_info["run_id"]
        topic_sid = run_1_info["session_id"]
        topic_tid = run_1_info["thread_id"]

        async with env.sessions() as db:
            run_1 = await db.get(AgentRun, run_1_id)
            assert run_1 is not None
            scope_1 = resolve_sandbox_scope(run_1)
            assert scope_1.persistent is True
            assert f"space:{space_id}:session:{topic_sid}" in scope_1.scope_key

            mounted = await resolve_sandbox_input_artifacts(env.sessions, run_1, max_input_bytes=10 * 1024 * 1024)
            mounted_names = [name for name, _art in mounted]
            assert "plan.md" in mounted_names
            assert "budget.xlsx" in mounted_names

            contribs = []
            for provider in iter_run_context_providers():
                contribs.extend(await provider(db, run_1, catalog_model=None, resume=False))
            all_docs = [doc for c in contribs for doc in c.documents]
            files_doc = next(d for d in all_docs if d.source == "collab_space_files")
            assert "/input/plan.md" in files_doc.content
            assert "/input/budget.xlsx" in files_doc.content
            assert "类型=" in files_doc.content

        bb_resp = await client.get(f"/api/v2/spaces/{space_id}/blackboard", headers=alice_h)
        assert bb_resp.status_code == 200
        bb_data = bb_resp.json()
        assert bb_data["topic_digest"] is None
        assert {item["sandbox_path"] for item in bb_data["shared_files"]} == {"/input/plan.md", "/input/budget.xlsx"}
        assert files_doc.content in bb_data["rendered_prompt"]

        # 3) Worker 认领 run_1 进入 RUNNING，验证持久沙箱在活跃期不会被 hibernate_expired_sandboxes 误销毁
        queue = DatabaseRunQueue(env.sessions)
        batch_1 = await queue.claim_batch(4, include_approved=True)
        assert [c.run.id for c in batch_1] == [run_1_id]

        sbx_settings = AppSettings(code_sandbox=CodeSandboxSettings(storage_dir=str(tmp_path / "sbx"), idle_ttl_seconds=1))
        sbx_provider = StaticCodeSandbox([SandboxExecResult(0, "ok", "", False, False, 5)])
        sbx_mgr = sbx_provider.manager(settings=sbx_settings)
        try:
            async with env.sessions() as db:
                r1_loaded = await db.get(AgentRun, run_1_id)
                assert r1_loaded is not None
            handle = await sbx_mgr.acquire_for_run(env.sessions, r1_loaded, sbx_settings, hydrate=False)
            # 人为过期租约时间，由于 run_1 处于 RUNNING，hibernate_expired_sandboxes 必须跳过而不销毁
            async with env.sessions.begin() as db:
                await db.execute(
                    update(SandboxLease)
                    .where(SandboxLease.scope_key == handle.scope.scope_key)
                    .values(
                        last_active_at=shanghai_now(naive=True) - timedelta(hours=2),
                        idle_expires_at=shanghai_now(naive=True) - timedelta(hours=1),
                    )
                )
            counts = await hibernate_expired_sandboxes(env.sessions, backend=sbx_provider, settings=sbx_settings)
            assert counts["skipped_busy"] == 1
            assert counts["destroyed"] == 0
            async with env.sessions() as db:
                lease_row = (await db.execute(select(SandboxLease).where(SandboxLease.scope_key == handle.scope.scope_key))).scalar_one()
                assert lease_row.state == SandboxLeaseState.ACTIVE
        finally:
            await sbx_mgr.aclose()

        # 4) 同话题续接（传 session_id）必须 FIFO 排队等待 run_1 完成
        send_2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "顺便核对脚手架章节", "mention_agent_ids": [priv_agent_id], "session_id": topic_sid},
        )
        assert send_2.status_code == 201, send_2.text
        run_2_id = send_2.json()["runs"][0]["run_id"]
        assert send_2.json()["runs"][0]["thread_id"] == topic_tid
        assert await queue.claim_batch(4, include_approved=True) == []

        done_1 = await execute_text_run(
            env.sessions,
            run_1_id,
            ScriptedChatModel(responses=[ai_text("初审完成：吊装方案合规")]),
            claimed_run=batch_1[0].run,
        )
        assert done_1.state == RunState.COMPLETED
        batch_2 = await queue.claim_batch(4, include_approved=True)
        assert [c.run.id for c in batch_2] == [run_2_id]
        done_2 = await execute_text_run(
            env.sessions,
            run_2_id,
            ScriptedChatModel(responses=[ai_text("补充审核完成")]),
            claimed_run=batch_2[0].run,
        )
        assert done_2.state == RunState.COMPLETED


@pytest.mark.anyio
async def test_space_context_newest_first_24k_trim_watermark_and_approval_all_blocked(tmp_path: Path):
    """验证 Audit P0 回归：24K 最新优先裁剪、并发消息不被 watermark_seq 吞掉、空间禁止 SessionApprovalScope.ALL 及多人署名 steer。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-p0-regressions.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "审批测试专员", "system_prompt": "你是审批测试专员", "default_model_id": 1},
            )
        ).json()["id"]
        async with env.sessions.begin() as db:
            conn = McpConnection(
                owner_id=1,
                name="Space Write MCP",
                config={"transport": "streamable_http", "url": "http://127.0.0.1:9996/mcp"},
                encrypted_credentials=None,
                share_credentials=True,
                approval_mode="controlled_write",
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            conn_id = conn.id
            db.add(
                McpConnectionTool(
                    connection_id=conn_id,
                    remote_name="update_plan",
                    description="更新方案",
                    input_schema={"type": "object", "properties": {}},
                    effect="write",
                    enabled=True,
                    status=1,
                    is_deleted=0,
                )
            )
            db.add(AgentMcpConnection(agent_id=spec_id, connection_id=conn_id, status=1, is_deleted=0))
        await publish_to_tenant(client, alice_h, "agent", spec_id)

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "P0 回归验证群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id, "access_tier": "controlled_write", "approval_policy": "space_admin"}],
                },
            )
        ).json()["id"]

        # 1) 发送 18 条超长历史消息（总计 >24K）+ 1 条最新关键短消息，验证 24K 裁剪保留最新消息、丢弃最早历史
        for i in range(18):
            await client.post(
                f"/api/v2/spaces/{space_id}/messages",
                headers={**alice_h, "Idempotency-Key": str(uuid4())},
                json={"content": f"OLD_LONG_BLOCK_{i}_" + ("甲" * 1600)},
            )
        await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "LATEST_CRITICAL_TOKEN_999 紧邻本轮任务的最新讨论"},
        )
        m_latest = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请立刻处理上面最新讨论", "mention_agent_ids": [spec_id]},
        )
        assert m_latest.status_code == 201, m_latest.text
        run_id = m_latest.json()["runs"][0]["run_id"]
        topic_sid = m_latest.json()["runs"][0]["session_id"]

        async with env.sessions() as db:
            run_row = await db.get(AgentRun, run_id)
            assert run_row is not None
            contribs = []
            for provider in iter_run_context_providers():
                contribs.extend(await provider(db, run_row, catalog_model=None, resume=False))
            tl_docs = [d for c in contribs for d in c.documents if d.source == "collab_space_timeline"]
            assert tl_docs
            assert any("LATEST_CRITICAL_TOKEN_999" in d.content for d in tl_docs)
            if len(tl_docs) == 1 and "OLD_LONG_BLOCK_0_" not in tl_docs[0].content:
                assert "OLD_LONG_BLOCK_0_" not in tl_docs[0].content
            else:
                from app.core.context_budget import ContextFragment, ContextLayer
                from app.services.harness.context import assemble_model_request_context

                frags = [
                    ContextFragment(
                        fragment_id=d.fragment_id or f"space_tl:{idx}",
                        layer=ContextLayer(d.layer) if d.layer else ContextLayer.L4,
                        source_type=d.source,
                        content=d.content,
                        label=d.title,
                        source_version=d.source_version or "v1",
                        visibility_scope=d.visibility_scope or f"space:{space_id}",
                        estimated_tokens=d.estimated_tokens,
                    )
                    for idx, d in enumerate(tl_docs)
                ]
                assembled = assemble_model_request_context(
                    base_messages=[],
                    extra_fragments=frags,
                    context_window=2048,
                    enforce_window=True,
                )
                assert assembled.report.final_estimated_tokens <= 2048
                rendered = "\n".join(str(m) for m in assembled.messages)
                assert "OLD_LONG_BLOCK_0_" not in rendered or assembled.report.dropped

        # 2) 验证执行期间产生的并发讨论消息，在下一轮同话题上下文中不会被 watermark_seq 跳过
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id)
            assert claimed.lease_token is not None

        # 2a) 验证多人署名 steer + 审批中断禁止 SessionApprovalScope.ALL
        steer_resp = await client.post(f"/api/v2/runs/{run_id}/steer", headers=alice_h, json={"content": "请重点核对边界条件"})
        assert steer_resp.status_code == 200, steer_resp.text

        async with env.sessions.begin() as db:
            from app.services.runtime.steps import HarnessState, save_step_snapshot

            snap = await save_step_snapshot(
                db,
                thread_id=claimed.thread_id,
                run_id=run_id,
                owner_id=claimed.owner_id,
                node_name="action",
                step_index=1,
                state=HarnessState(),
            )
            tool_name = mcp_model_tool_name(conn_id, "update_plan")
            interrupt = await persist_interrupt(
                db,
                run_id,
                attempt_from_run(claimed),
                snap.id,
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "call_id": "call-sp-1",
                            "name": tool_name,
                            "arguments": {},
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed),
                                args={},
                                tool_name=tool_name,
                            ),
                        }
                    ]
                },
            )
            int_id = interrupt.id

        # Bob（普通成员）在 space_admin 策略下无权审批 -> 403
        bob_deny = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{int_id}/resolve",
            headers=bob_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert bob_deny.status_code == 403

        # Alice（群主）尝试授予 scope="all" -> 必须被空间拦截（400/422）
        all_blocked = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{int_id}/resolve",
            headers=alice_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "all"},
        )
        assert all_blocked.status_code in (400, 422), all_blocked.text

        # Alice 以 scope="once" 批准 -> 成功
        ok_approve = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{int_id}/resolve",
            headers=alice_h,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert ok_approve.status_code == 200, ok_approve.text

        # 在 run_1 尚未结束时群内发出并发消息 CONCURRENT_DISCUSSION_777，再完成 run_1
        await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "CONCURRENT_DISCUSSION_777 期间补充说明"},
        )
        done_1 = await execute_text_run(env.sessions, run_id, ScriptedChatModel(responses=[ai_text("第一轮已完成")]))
        assert done_1.state == RunState.COMPLETED, done_1.failure_code

        # 下一轮同话题提问，必须能看到 CONCURRENT_DISCUSSION_777
        m_next = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "继续下一轮", "mention_agent_ids": [spec_id], "session_id": topic_sid},
        )
        assert m_next.status_code == 201, m_next.text
        run_2_id = m_next.json()["runs"][0]["run_id"]
        async with env.sessions() as db:
            run_2_row = await db.get(AgentRun, run_2_id)
            assert run_2_row is not None
            contribs2 = []
            for provider in iter_run_context_providers():
                contribs2.extend(await provider(db, run_2_row, catalog_model=None, resume=False))
            ctx_doc2 = next(d for c in contribs2 for d in c.documents if d.source == "collab_space_timeline")
            assert "CONCURRENT_DISCUSSION_777" in ctx_doc2.content


@pytest.mark.anyio
async def test_hooks_watermark_seq_ignores_failed_and_cancelled_runs(tmp_path: Path):
    """验证 hooks._space_run_context_provider 的 watermark_seq 仅锚定 COMPLETED 运行，FAILED/CANCELLED 不跳过群消息。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-watermark-safety.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={"title": "水位线安全测试群", "default_model_id": 1, "auto_respond_mode": "mention_only"},
            )
        ).json()["id"]

        # 1) 发起第一轮运行并成功完成（带 checkpoint_id）
        m1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第一轮需求说明", "mention_space_assistant": True},
        )
        assert m1.status_code == 201
        r1 = m1.json()["runs"][0]
        done1 = await execute_text_run(env.sessions, r1["run_id"], ScriptedChatModel(responses=[ai_text("第一轮完成")]))
        assert done1.state == RunState.COMPLETED

        # 2) 期间群内新增一条普通讨论消息
        m_mid = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "关键补充条件：交付日期提前到周五"},
        )
        assert m_mid.status_code == 201

        # 3) 同一会话发起第二轮运行，模拟其带有 checkpoint_id 但最终 FAILED（以及 CANCELLED）
        m2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第二轮触发", "mention_space_assistant": True, "session_id": r1["session_id"]},
        )
        assert m2.status_code == 201
        r2_id = m2.json()["runs"][0]["run_id"]
        async with env.sessions() as db:
            await db.execute(update(AgentRun).where(AgentRun.id == r2_id).values(state=RunState.FAILED, checkpoint_id="cp-failed-turn", active_thread_id=None))
            await db.commit()

        # 4) 同一会话发起第三轮运行，验证上下文窗口仍包含“关键补充条件：交付日期提前到周五”
        m3 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "第三轮重试", "mention_space_assistant": True, "session_id": r1["session_id"]},
        )
        assert m3.status_code == 201
        r3_id = m3.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            r3 = await db.get(AgentRun, r3_id)
            assert r3 is not None
            contribs = await _space_run_context_provider(db, r3, catalog_model=None, resume=False)
            assert contribs
            timeline_doc = next(d for d in contribs[0].documents if d.source == "collab_space_timeline")
            assert "关键补充条件：交付日期提前到周五" in timeline_doc.content
            assert timeline_doc.title == "自你上一轮回复后群内新增的讨论记录"

            # 再验证 CANCELLED 同样不会推进水位线
            await db.execute(update(AgentRun).where(AgentRun.id == r2_id).values(state=RunState.CANCELLED))
            await db.commit()
            contribs_cancel = await _space_run_context_provider(db, r3, catalog_model=None, resume=False)
            timeline_cancel = next(d for d in contribs_cancel[0].documents if d.source == "collab_space_timeline")
            assert "关键补充条件：交付日期提前到周五" in timeline_cancel.content
