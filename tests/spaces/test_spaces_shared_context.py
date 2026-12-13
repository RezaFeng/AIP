# -*- coding: utf-8 -*-
"""协作空间共享群文件自动挂载、常驻主线程 FIFO 排队、持久沙箱作用域与上下文重置测试。"""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from uuid import uuid4

from openpyxl import Workbook
import pytest

from app.core.enums.common import UserRole
from app.core.enums.run import RunState
from app.models.run import AgentRun
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.harness.engine import execute_text_run
from app.services.runs.hooks import iter_run_context_providers
from app.services.sandbox.sessions import resolve_sandbox_scope
from app.services.worker.queue import DatabaseRunQueue
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="bob", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_space_shared_files_auto_mount_and_primary_agent_thread_fifo_queue(tmp_path: Path):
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
                    "visibility": "private",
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
                    "member_user_ids": [2],
                    "agents": [{"agent_id": priv_agent_id, "credential_mode": "shared_delegated"}],
                },
            )
        ).json()["id"]

        agents_before = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=bob_h)).json()
        expert = next(a for a in agents_before if a["agent_id"] == priv_agent_id)
        primary_tid = expert["primary_thread_id"]
        assert primary_tid

        # 1) Alice 上传两个群文件（Markdown + 合法的 xlsx 表格）
        wb = Workbook()
        wb.active.append(["项目", "预算"])
        wb.active.append(["吊装工程", 120000])
        xlsx_buf = BytesIO()
        wb.save(xlsx_buf)
        up = await client.post(
            f"/api/v2/spaces/{space_id}/files/upload",
            headers=alice_h,
            files=[
                ("files", ("plan.md", b"# Plan v1\nSafe lifting procedure", "text/markdown")),
                (
                    "files",
                    (
                        "budget.xlsx",
                        xlsx_buf.getvalue(),
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    ),
                ),
            ],
        )
        assert up.status_code == 201, up.text
        uploaded = {item["filename"]: item for item in up.json()}
        xlsx_art_id = uploaded["budget.xlsx"]["artifact_id"]

        # 2) Bob 不传 artifact_ids 直接 @方案审核专家 -> 应自动挂载群共享文件至 /input 并注入文件目录上下文
        send_1 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**bob_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@方案审核专家 请审核群里的方案和预算表", "mention_agent_ids": [priv_agent_id]},
        )
        assert send_1.status_code == 201, send_1.text
        run_1_info = send_1.json()["runs"][0]
        run_1_id = run_1_info["run_id"]
        assert run_1_info["thread_id"] == primary_tid

        async with env.sessions() as db:
            run_1 = await db.get(AgentRun, run_1_id)
            assert run_1 is not None
            assert run_1.active_thread_id is None
            # 持久沙箱作用域归属到 (space_id, thread_id)
            scope_1 = resolve_sandbox_scope(run_1)
            assert scope_1.persistent is True
            assert f"space:{space_id}:thread:{primary_tid}" in scope_1.scope_key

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

        # 3) Worker 认领 run_1 进入 RUNNING 后，Alice 直接发第二条 @方案审核专家（不传 reply_to_seq，且把 xlsx 放进 context_artifact_ids）
        queue = DatabaseRunQueue(env.sessions)
        batch_1 = await queue.claim_batch(4, include_approved=True)
        assert [c.run.id for c in batch_1] == [run_1_id]

        send_2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "@方案审核专家 顺便把脚手架章节和预算表核对一下",
                "mention_agent_ids": [priv_agent_id],
                "artifact_ids": [xlsx_art_id],
                "context_artifact_ids": [xlsx_art_id],
            },
        )
        assert send_2.status_code == 201, send_2.text
        run_2_info = send_2.json()["runs"][0]
        run_2_id = run_2_info["run_id"]
        assert run_2_info["thread_id"] == primary_tid
        assert run_2_info["state"] == "queued"

        # 4) run_1 仍在 RUNNING 时，DatabaseRunQueue 必须阻塞 run_2，不能并发抢占同一主线程
        batch_while_busy = await queue.claim_batch(4, include_approved=True)
        assert batch_while_busy == []

        # 5) 完成 run_1 后，DatabaseRunQueue 立刻可认领 run_2 并续接同一主线程完成执行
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
            ScriptedChatModel(responses=[ai_text("补充审核完成：脚手架与预算表已核对")]),
            claimed_run=batch_2[0].run,
        )
        assert done_2.state == RunState.COMPLETED

        # 按 agent_id 筛选任务列表返回该 Agent 的两条历史运行
        filtered_runs = (await client.get(f"/api/v2/spaces/{space_id}/runs?agent_id={priv_agent_id}", headers=bob_h)).json()
        assert {r["run_id"] for r in filtered_runs} == {run_1_id, run_2_id}

        # 6) 重置该 Agent 群内主线程后，primary_thread_id 轮换为新线程 ID
        reset_resp = await client.post(f"/api/v2/spaces/{space_id}/agents/{priv_agent_id}/reset-thread", headers=bob_h)
        assert reset_resp.status_code == 200, reset_resp.text
        new_tid = reset_resp.json()["new_thread_id"]
        assert new_tid != primary_tid
        agents_after = (await client.get(f"/api/v2/spaces/{space_id}/agents", headers=bob_h)).json()
        assert next(a for a in agents_after if a["agent_id"] == priv_agent_id)["primary_thread_id"] == new_tid
