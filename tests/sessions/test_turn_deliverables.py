# -*- coding: utf-8 -*-
"""Turn 级交付聚合、产物可见性分层、/workspace/output/ 自动发布与会话文件总览测试。"""

from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import RunEventType
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.artifact import Artifact
from app.models.run import AgentRun, AgentRunEvent
from app.services.artifacts.blob import read_blob
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.builtin.workspace import publish_workspace_output_deliverables
from tests.sessions._helpers import session_test_env
from tests.support.v2 import TestUserSpec

_USERS = (
    TestUserSpec(id=1, username="deliv-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="deliv-owner", role=UserRole.USER),
    TestUserSpec(id=3, username="deliv-other", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_turn_deliverable_aggregation_visibility_supersede_and_session_files(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")
        other_headers = env.auth("deliv-other")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "交付聚合测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        # 1. 第 1 轮：主控委派子代理产出 1 份正式交付物 + 1 份内部交接文件
        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请帮我出番茄时钟方案"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        child_deliverable_id = str(uuid4())
        child_internal_id = str(uuid4())
        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            child1 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="产品经理",
                model_id=1,
                input_text="设计番茄时钟方案",
                request_key=f"td-c1-{uuid4().hex[:8]}",
            )
            child1_id = child1.id
            child1_thread_id = child1.thread_id
            child1 = await claim_run(db, child1_id)
            assert child1.lease_token is not None
            db.add_all(
                [
                    Artifact(
                        id=child_deliverable_id,
                        owner_id=2,
                        run_id=child1_id,
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="tomato_prd.md",
                        state=ArtifactState.READY,
                        filename="tomato_prd.md",
                        media_type="text/markdown",
                        byte_size=1024,
                        sha256="b" * 64,
                        storage_key=f"test/{child_deliverable_id}/tomato_prd.md",
                        status=1,
                        is_deleted=0,
                    ),
                    Artifact(
                        id=child_internal_id,
                        owner_id=2,
                        run_id=child1_id,
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.INTERNAL.value,
                        source_path="scratch_metrics.json",
                        state=ArtifactState.READY,
                        filename="scratch_metrics.json",
                        media_type="application/json",
                        byte_size=256,
                        sha256="c" * 64,
                        storage_key=f"test/{child_internal_id}/scratch_metrics.json",
                        status=1,
                        is_deleted=0,
                    ),
                ]
            )
            await complete_run(db, child1_id, child1.lease_token, final_text="方案已完成。")
            await complete_run(db, main1_id, main1.lease_token, final_text="产品经理已完成方案交付。")

        # 主对话消息应自动呈现子代理正式交付物（带溯源）且过滤 internal 产物
        msgs_resp = await client.get(f"/api/v2/sessions/{session_id}/messages", headers=owner_headers)
        assert msgs_resp.status_code == 200, msgs_resp.text
        main1_msg = next(m for m in msgs_resp.json()["items"] if m["run_id"] == main1_id and m["role"] == "assistant")
        assert len(main1_msg["artifacts"]) == 1
        art = main1_msg["artifacts"][0]
        assert art["artifact_id"] == child_deliverable_id
        assert art["filename"] == "tomato_prd.md"
        assert art["producer_name"] == "产品经理"
        assert art["producer_thread_id"] == child1_thread_id
        assert art["visibility"] == "deliverable"

        # 实时流使用的 /runs/{main_id}/artifacts?include_children=true 与历史加载完全一致
        live_arts_resp = await client.get(
            f"/api/v2/runs/{main1_id}/artifacts?include_children=true",
            headers=owner_headers,
        )
        assert live_arts_resp.status_code == 200, live_arts_resp.text
        live_arts = live_arts_resp.json()
        assert [item["id"] for item in live_arts] == [child_deliverable_id]
        assert live_arts[0]["producer_name"] == "产品经理"
        assert live_arts[0]["producer_thread_id"] == child1_thread_id

        # 默认 include_children=false 保持向后兼容，仅返回主运行自身产物
        own_arts_resp = await client.get(f"/api/v2/runs/{main1_id}/artifacts", headers=owner_headers)
        assert own_arts_resp.status_code == 200
        assert own_arts_resp.json() == []

        # 2. 主控在同一 Turn 内重新发布同名定稿 -> 主控版本自动覆盖子代理旧版，且子代理详情仍保留审计记录
        main_revised_id = str(uuid4())
        async with env.sessions.begin() as db:
            db.add(
                Artifact(
                    id=main_revised_id,
                    owner_id=2,
                    run_id=main1_id,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                    source_path="tomato_prd.md",
                    state=ArtifactState.READY,
                    filename="tomato_prd.md",
                    media_type="text/markdown",
                    byte_size=2048,
                    sha256="d" * 64,
                    storage_key=f"test/{main_revised_id}/tomato_prd.md",
                    status=1,
                    is_deleted=0,
                )
            )

        msgs_resp2 = await client.get(f"/api/v2/sessions/{session_id}/messages", headers=owner_headers)
        main1_msg2 = next(m for m in msgs_resp2.json()["items"] if m["run_id"] == main1_id and m["role"] == "assistant")
        assert len(main1_msg2["artifacts"]) == 1
        assert main1_msg2["artifacts"][0]["artifact_id"] == main_revised_id
        assert main1_msg2["artifacts"][0]["producer_name"] is None

        # 子代理详情仍完整保留它自己的两份产物（含 internal）用于审计
        sub_detail = (
            await client.get(f"/api/v2/sessions/{session_id}/subagents/{child1_thread_id}", headers=owner_headers)
        ).json()
        sub_art_ids = {a["artifact_id"] for a in sub_detail["turns"][0]["artifacts"]}
        assert sub_art_ids == {child_deliverable_id, child_internal_id}

        # 3. 会话文件总览按文件名呈现最新版并统计版本数，且排除 internal 产物，隔离非所有者
        files_resp = await client.get(f"/api/v2/sessions/{session_id}/files", headers=owner_headers)
        assert files_resp.status_code == 200, files_resp.text
        files = files_resp.json()
        assert len(files) == 1
        assert files[0]["artifact_id"] == main_revised_id
        assert files[0]["filename"] == "tomato_prd.md"
        assert files[0]["version_count"] == 2
        assert files[0]["producer_name"] == "主控助手"

        forbidden = await client.get(f"/api/v2/sessions/{session_id}/files", headers=other_headers)
        assert forbidden.status_code == 404


@pytest.mark.anyio
async def test_workspace_output_auto_publishes_deliverables_and_skips_readonly(tmp_path: Path) -> None:
    """验证写入 /workspace/output/ 的最终交付物在结束前自动发布为 READY 产物，忽略非 output / 非白名单扩展名及只读运行。"""
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "output 自动发布"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "在 /workspace/output/ 生成交付报告"},
        )
        assert run_resp.status_code == 201
        run_id = run_resp.json()["id"]

        async with env.sessions.begin() as db:
            run = await claim_run(db, run_id)
            assert run.lease_token is not None
            lease = run.lease_token

        sandbox_root = tmp_path / "sandbox-store"
        settings = AppSettings(
            artifact=ArtifactStorageSettings(),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
        )
        manager = SandboxSessionManager(settings=settings)
        try:
            backend = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run, settings=settings)
            workspace = wrap_run_workspace(backend, readonly=False)
            cap = SandboxWorkspaceCapability(workspace, backend=backend)

            # 1. 未触发沙箱获取（was_acquired=False）时零冷启动直接返回空
            assert await publish_workspace_output_deliverables(env.sessions, run, lease, [cap], settings=settings) == []

            # 2. 在 /workspace/output/ 写入合法交付物（含编辑覆写、嵌套目录与同名嵌套防重名），以及应被忽略的草稿/隐藏文件/不支持后缀/空文件
            await workspace.write_bytes("/workspace/scratch.md", b"internal scratch not in output")
            await workspace.write_bytes("/workspace/output/plan.md", b"# Plan v1")
            await workspace.write_bytes("/workspace/output/plan.md", b"# Plan v2\nFinal deliverable.")
            await workspace.write_bytes("/workspace/output/report.md", "# 报告\n结论".encode("utf-8"))
            await workspace.write_bytes("/workspace/output/sub/report.md", "# 附表\n明细".encode("utf-8"))
            await workspace.write_bytes("/workspace/output/nested/metrics.csv", b"k,v\nusers,120\n")
            await workspace.write_bytes("/workspace/output/.hidden.md", b"ignore")
            await workspace.write_bytes("/workspace/output/ignored.exe", b"binary")
            await workspace.write_bytes("/workspace/output/empty.md", b"")

            published = await publish_workspace_output_deliverables(env.sessions, run, lease, [cap], settings=settings)
            by_name = {item["filename"]: item for item in published}
            assert set(by_name) == {"plan.md", "report.md", "sub-report.md", "metrics.csv"}
            assert by_name["plan.md"]["source_path"] == "output/plan.md"
            assert by_name["report.md"]["source_path"] == "output/report.md"
            assert by_name["sub-report.md"]["source_path"] == "output/sub/report.md"
            assert by_name["metrics.csv"]["source_path"] == "output/nested/metrics.csv"

            async with env.sessions() as db:
                plan_row = await db.get(Artifact, by_name["plan.md"]["artifact_id"])
                assert plan_row is not None
                assert plan_row.state == ArtifactState.READY
                assert plan_row.visibility == ArtifactVisibility.DELIVERABLE.value
                assert (
                    await read_blob(plan_row.storage_key, max_bytes=1024 * 1024, settings=settings.artifact)
                    == b"# Plan v2\nFinal deliverable."
                )

                pub_events = list(
                    (
                        await db.scalars(
                            select(AgentRunEvent).where(
                                AgentRunEvent.run_id == run_id,
                                AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                            )
                        )
                    ).all()
                )
                assert {ev.artifact_id for ev in pub_events} == {item["artifact_id"] for item in published}

            # 3. 只读模式运行直接跳过自动发布
            readonly_run = AgentRun(
                id=run.id,
                owner_id=run.owner_id,
                session_id=run.session_id,
                thread_id=run.thread_id,
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                state=run.state,
            )
            assert await publish_workspace_output_deliverables(env.sessions, readonly_run, lease, [cap], settings=settings) == []
        finally:
            await manager.aclose()
