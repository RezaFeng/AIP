# -*- coding: utf-8 -*-
"""Turn 级交付聚合、产物可见性分层、/workspace/output/ 自动发布与会话文件总览测试。"""

import json
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

from loguru import logger
from pydantic_ai.exceptions import ModelRetry
import pytest
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import RunEventType, RunState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.artifact import Artifact
from app.models.run import AgentRun, AgentRunEvent
from app.services.artifacts.blob import read_blob
from app.services.runtime.steps import RuntimeRunConfig
from app.services.runtime.execution import RunExecutionContext, handle_execution_exception
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.lifecycle import attempt_from_run, create_run
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
import app.services.tools.builtin.workspace as workspace_tools_mod
from app.services.tools.builtin.workspace import present_files_tool, publish_workspace_output_deliverables
from app.services.tools.bindings import ResolvedToolset, ToolContext
from tests.sessions._helpers import session_test_env
from tests.support.models import invoke_tool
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
            await complete_run(db, child1_id, attempt_from_run(child1), final_text="方案已完成。")
            await complete_run(db, main1_id, attempt_from_run(main1), final_text="产品经理已完成方案交付。")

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
        sub_detail = (await client.get(f"/api/v2/sessions/{session_id}/subagents/{child1_thread_id}", headers=owner_headers)).json()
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
            import io as _io
            import zipfile as _zipfile

            _zip_buf = _io.BytesIO()
            with _zipfile.ZipFile(_zip_buf, "w") as _zf:
                _zf.writestr("chart.txt", b"ok")
            await workspace.write_bytes("/workspace/output/bundle.zip", _zip_buf.getvalue())
            await workspace.write_bytes("/workspace/output/.hidden.md", b"ignore")
            await workspace.write_bytes("/workspace/output/ignored.exe", b"binary")
            await workspace.write_bytes("/workspace/output/scratch.tmp", b"temp")
            await workspace.write_bytes("/workspace/output/empty.md", b"")

            published = await publish_workspace_output_deliverables(env.sessions, run, lease, [cap], settings=settings)
            by_name = {item["filename"]: item for item in published}
            assert set(by_name) == {"plan.md", "report.md", "sub-report.md", "metrics.csv", "bundle.zip"}
            assert by_name["plan.md"]["source_path"] == "output/plan.md"
            assert by_name["report.md"]["source_path"] == "output/report.md"
            assert by_name["sub-report.md"]["source_path"] == "output/sub/report.md"
            assert by_name["metrics.csv"]["source_path"] == "output/nested/metrics.csv"

            async with env.sessions() as db:
                plan_row = await db.get(Artifact, by_name["plan.md"]["artifact_id"])
                assert plan_row is not None
                assert plan_row.state == ArtifactState.READY
                assert plan_row.visibility == ArtifactVisibility.DELIVERABLE.value
                assert await read_blob(plan_row.storage_key, max_bytes=1024 * 1024, settings=settings.artifact) == b"# Plan v2\nFinal deliverable."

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


@pytest.mark.anyio
async def test_workspace_output_cross_turn_dedup_and_failed_retry(tmp_path: Path) -> None:
    """验证跨轮同路径同摘要静默去重、内容更新后正常发布新版，以及失败轮次不计入去重基线。"""
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "跨轮去重测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        sandbox_root = tmp_path / "sandbox-dedup"
        settings = AppSettings(
            artifact=ArtifactStorageSettings(),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
        )
        manager = SandboxSessionManager(settings=settings)
        try:
            # Turn 1：发布 output/report.md (v1) 并完成运行
            r1_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "第一轮产出报告"},
            )
            assert r1_resp.status_code == 201
            async with env.sessions.begin() as db:
                run1 = await claim_run(db, r1_resp.json()["id"])
                assert run1.lease_token is not None
                lease1 = run1.lease_token

            backend1 = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run1, settings=settings)
            ws1 = wrap_run_workspace(backend1, readonly=False)
            cap1 = SandboxWorkspaceCapability(ws1, backend=backend1)
            await ws1.write_bytes("/workspace/output/report.md", b"# Report v1\n")

            pub1 = await publish_workspace_output_deliverables(env.sessions, run1, lease1, [cap1], settings=settings)
            assert len(pub1) == 1
            assert pub1[0]["filename"] == "report.md"
            assert pub1[0]["source_path"] == "output/report.md"

            async with env.sessions.begin() as db:
                await complete_run(db, run1.id, attempt_from_run(run1), final_text="Turn 1 done")

            # Turn 2：未改动 report.md -> 静默跳过且不进入 skipped_out
            r2_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "第二轮未改报告"},
            )
            assert r2_resp.status_code == 201
            async with env.sessions.begin() as db:
                run2 = await claim_run(db, r2_resp.json()["id"])
                assert run2.lease_token is not None
                lease2 = run2.lease_token

            backend2 = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run2, settings=settings)
            ws2 = wrap_run_workspace(backend2, readonly=False)
            cap2 = SandboxWorkspaceCapability(ws2, backend=backend2)
            assert await ws2.exists("/workspace/output/report.md")

            skipped2: list[dict[str, Any]] = []
            pub2_unchanged = await publish_workspace_output_deliverables(env.sessions, run2, lease2, [cap2], settings=settings, skipped_out=skipped2)
            assert pub2_unchanged == []
            assert skipped2 == []

            # Turn 2 修改为 v2 后可正常发布新版
            await ws2.write_bytes("/workspace/output/report.md", b"# Report v2\nUpdated.")
            pub2_updated = await publish_workspace_output_deliverables(env.sessions, run2, lease2, [cap2], settings=settings)
            assert len(pub2_updated) == 1
            assert pub2_updated[0]["artifact_id"] != pub1[0]["artifact_id"]
            async with env.sessions() as db:
                row2 = await db.get(Artifact, pub2_updated[0]["artifact_id"])
                assert row2 is not None
                assert await read_blob(row2.storage_key, max_bytes=1024 * 1024, settings=settings.artifact) == b"# Report v2\nUpdated."
            async with env.sessions.begin() as db:
                await complete_run(db, run2.id, attempt_from_run(run2), final_text="Turn 2 done")

            # Turn 3 发布新文件 retry.md 但运行以 FAILED 结束 -> 下一轮同内容文件应可正常发布
            r3_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "第三轮失败"},
            )
            assert r3_resp.status_code == 201
            async with env.sessions.begin() as db:
                run3 = await claim_run(db, r3_resp.json()["id"])
                assert run3.lease_token is not None
                lease3 = run3.lease_token

            backend3 = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run3, settings=settings)
            ws3 = wrap_run_workspace(backend3, readonly=False)
            cap3 = SandboxWorkspaceCapability(ws3, backend=backend3)
            await ws3.write_bytes("/workspace/output/retry.md", b"# Retry Draft\n")
            pub3 = await publish_workspace_output_deliverables(env.sessions, run3, lease3, [cap3], settings=settings)
            assert [item["filename"] for item in pub3] == ["retry.md"]
            async with env.sessions.begin() as db:
                await fail_run(db, run3.id, attempt_from_run(run3), "runtime_error")

            # Turn 4：不改动 retry.md，仅因 Turn 3 为 failed，retry.md 应重新发布；report.md 仍被去重跳过
            r4_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "第四轮重试"},
            )
            assert r4_resp.status_code == 201
            async with env.sessions.begin() as db:
                run4 = await claim_run(db, r4_resp.json()["id"])
                assert run4.lease_token is not None
                lease4 = run4.lease_token

            backend4 = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run4, settings=settings)
            ws4 = wrap_run_workspace(backend4, readonly=False)
            cap4 = SandboxWorkspaceCapability(ws4, backend=backend4)
            assert await ws4.exists("/workspace/output/retry.md")
            skipped4: list[dict[str, Any]] = []
            pub4 = await publish_workspace_output_deliverables(env.sessions, run4, lease4, [cap4], settings=settings, skipped_out=skipped4)
            assert [item["filename"] for item in pub4] == ["retry.md"]
            assert skipped4 == []
        finally:
            await manager.aclose()


@pytest.mark.anyio
async def test_workspace_output_single_file_fault_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证单文件读取（PermissionError）或持久化（RuntimeError）失败时，不影响同轮其余交付物正常发布。"""
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "单文件故障隔离"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        r1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "测试读取故障隔离"},
        )
        assert r1_resp.status_code == 201
        async with env.sessions.begin() as db:
            run1 = await claim_run(db, r1_resp.json()["id"])
            assert run1.lease_token is not None
            lease1 = run1.lease_token

        sandbox_root = tmp_path / "sandbox-isolation"
        settings = AppSettings(
            artifact=ArtifactStorageSettings(),
            code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(sandbox_root)),
        )
        manager = SandboxSessionManager(settings=settings)
        try:
            backend1 = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run1, settings=settings)
            ws1 = wrap_run_workspace(backend1, readonly=False)
            cap1 = SandboxWorkspaceCapability(ws1, backend=backend1)
            await ws1.write_bytes("/workspace/output/a.md", b"# File A")
            await ws1.write_bytes("/workspace/output/b.md", b"# File B")

            # 1. 模拟 a.md 读取抛 PermissionError -> b.md 正常发布为 READY，a.md 进入 skipped_out
            orig_open = workspace_tools_mod._open_publishable_file

            def _faulty_open(workspace: Any, capability: Any, path: str, *, max_bytes: int) -> Any:
                if path == "/workspace/output/a.md":
                    raise PermissionError("模拟宿主机权限拒绝")
                return orig_open(workspace, capability, path, max_bytes=max_bytes)

            monkeypatch.setattr(workspace_tools_mod, "_open_publishable_file", _faulty_open)
            skipped_read: list[dict[str, Any]] = []
            pub1 = await publish_workspace_output_deliverables(env.sessions, run1, lease1, [cap1], settings=settings, skipped_out=skipped_read)
            assert [item["filename"] for item in pub1] == ["b.md"]
            assert len(skipped_read) == 1
            assert skipped_read[0]["filename"] == "a.md"
            assert "PermissionError" in skipped_read[0]["reason"]
            async with env.sessions.begin() as db:
                b_row = await db.get(Artifact, pub1[0]["artifact_id"])
                assert b_row is not None
                assert b_row.state == ArtifactState.READY
                await complete_run(db, run1.id, attempt_from_run(run1), final_text="done 1")

            monkeypatch.setattr(workspace_tools_mod, "_open_publishable_file", orig_open)

            # 2. 模拟持久化抛 RuntimeError -> 另一文件正常发布为 READY，异常文件进入 skipped_out
            r2_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "测试持久化故障隔离"},
            )
            assert r2_resp.status_code == 201
            async with env.sessions.begin() as db:
                run2 = await claim_run(db, r2_resp.json()["id"])
                assert run2.lease_token is not None
                lease2 = run2.lease_token

            backend2 = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run2, settings=settings)
            ws2 = wrap_run_workspace(backend2, readonly=False)
            cap2 = SandboxWorkspaceCapability(ws2, backend=backend2)
            await ws2.write_bytes("/workspace/output/c.md", b"# File C")
            await ws2.write_bytes("/workspace/output/d.md", b"# File D")

            import app.services.artifacts.store as _artifact_store_mod

            orig_stage = _artifact_store_mod.stage_generated_artifact_from_path

            async def _faulty_stage(*args: Any, **kwargs: Any) -> Any:
                if kwargs.get("source_path") == "output/c.md":
                    raise RuntimeError("模拟对象存储持久化异常")
                return await orig_stage(*args, **kwargs)

            monkeypatch.setattr(_artifact_store_mod, "stage_generated_artifact_from_path", _faulty_stage)
            skipped_persist: list[dict[str, Any]] = []
            pub2 = await publish_workspace_output_deliverables(env.sessions, run2, lease2, [cap2], settings=settings, skipped_out=skipped_persist)
            published_names = {item["filename"] for item in pub2}
            assert "d.md" in published_names
            assert "c.md" not in published_names
            assert any(item["filename"] == "c.md" and "交付物持久化异常" in item["reason"] for item in skipped_persist)
            d_item = next(item for item in pub2 if item["filename"] == "d.md")
            async with env.sessions() as db:
                d_row = await db.get(Artifact, d_item["artifact_id"])
                assert d_row is not None
                assert d_row.state == ArtifactState.READY
        finally:
            await manager.aclose()


@pytest.mark.anyio
async def test_handle_execution_exception_logs_runtime_error_with_traceback(tmp_path: Path) -> None:
    """验证 handle_execution_exception 对未预期内部异常落为 runtime_error 并打印 ERROR 级别含异常堆栈日志。"""
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "异常日志可观测性"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "触发未预期异常"},
        )
        assert run_resp.status_code == 201
        async with env.sessions.begin() as db:
            run = await claim_run(db, run_resp.json()["id"])
            assert run.lease_token is not None
            attempt = attempt_from_run(run)

        ctx = RunExecutionContext(
            sessions=env.sessions,
            run=run,
            attempt=attempt,
            model=cast(Any, None),
            catalog_model=None,
            resolved_toolset=ResolvedToolset(),
            interrupt=None,
            session_allowed_names=frozenset(),
            input_content="触发未预期异常",
            runtime_config=RuntimeRunConfig(
                run_id=run.id,
                owner_id=run.owner_id,
                thread_id=run.thread_id,
                model_id=run.model_id,
                tool_names=(),
            ),
            resume=False,
            resolve_tools=None,
            settings=AppSettings(),
            cancel_poll_seconds=0.1,
            timeout_seconds=15,
        )

        captured: list[tuple[str, str, Any]] = []

        def _sink(message: Any) -> None:
            record = message.record
            captured.append((record["level"].name, record["message"], record["exception"]))

        sink_id = logger.add(_sink, level="ERROR")
        try:
            try:
                raise PermissionError("simulated permission denied on deliverable")
            except PermissionError as exc:
                finished = await handle_execution_exception(ctx, exc)
        finally:
            logger.remove(sink_id)

        assert finished.state == RunState.FAILED
        assert finished.failure_code == "runtime_error"
        error_logs = [entry for entry in captured if entry[0] == "ERROR" and run.id in entry[1]]
        assert error_logs, f"未捕获到包含 run_id={run.id} 的 ERROR 日志: {captured}"
        level, msg, exc_info = error_logs[0]
        assert level == "ERROR"
        assert "PermissionError" in msg
        assert exc_info is not None
        assert exc_info.type is PermissionError
        assert exc_info.traceback is not None


@pytest.mark.anyio
async def test_present_files_tool_and_output_auto_publish_idempotency(tmp_path: Path) -> None:
    """验证 present_files 即时发布、与 /workspace/output/ 自动发布同轮幂等去重、负向校验与只读拦截。"""
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(backend="bwrap", storage_dir=str(tmp_path / "sandbox-present-files")),
    )
    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "present_files 测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "生成报告并立即发布"},
        )
        assert run_resp.status_code == 201
        async with env.sessions.begin() as db:
            run = await claim_run(db, run_resp.json()["id"])
            assert run.lease_token is not None
            lease = run.lease_token

        manager = SandboxSessionManager(settings=settings)
        try:
            backend = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run, settings=settings)
            ws = wrap_run_workspace(backend, readonly=False)
            cap = SandboxWorkspaceCapability(ws, backend=backend)

            await ws.write_bytes("/workspace/reports/final.md", b"# Final Report\n")
            await ws.write_bytes("/workspace/output/summary.md", b"# Summary\n")
            await ws.write_bytes("/workspace/empty.txt", b"")
            await ws.write_bytes("/workspace/bad.exe", b"MZ")
            await ws.write_bytes("/workspace/reports/extra.md", b"# Extra\n")

            ctx = ToolContext(env.sessions, run.id, run.owner_id, lease, settings=settings, sandbox_manager=manager)
            presenter = present_files_tool(ctx)

            # 1. 一次发布 /workspace/reports/final.md（非 output 目录）和 /workspace/output/summary.md
            raw_out = await invoke_tool(
                presenter,
                ctx,
                {"paths": ["/workspace/reports/final.md", "/workspace/output/summary.md"]},
            )
            payload = json.loads(raw_out)
            assert payload["failed"] == []
            assert {item["filename"] for item in payload["published"]} == {"final.md", "summary.md"}
            assert {item["workspace_path"] for item in payload["published"]} == {
                "/workspace/reports/final.md",
                "/workspace/output/summary.md",
            }

            async with env.sessions() as db:
                artifacts = (await db.scalars(select(Artifact).where(Artifact.run_id == run.id))).all()
                events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                        )
                    )
                ).all()
            assert len(artifacts) == 2
            assert all(a.state == ArtifactState.READY and a.visibility == ArtifactVisibility.DELIVERABLE.value for a in artifacts)
            assert len(events) == 2
            by_name = {a.filename: a for a in artifacts}
            assert await read_blob(by_name["final.md"].storage_key, max_bytes=1024, settings=settings.artifact) == b"# Final Report\n"
            assert await read_blob(by_name["summary.md"].storage_key, max_bytes=1024, settings=settings.artifact) == b"# Summary\n"

            # 2. 同一轮结束时调用 publish_workspace_output_deliverables 扫描 /workspace/output/ 应完全幂等
            auto_pub = await publish_workspace_output_deliverables(env.sessions, run, lease, [cap], settings=settings)
            assert [item["filename"] for item in auto_pub] == ["summary.md"]
            assert auto_pub[0]["artifact_id"] == by_name["summary.md"].id
            async with env.sessions() as db:
                artifacts_after = (await db.scalars(select(Artifact).where(Artifact.run_id == run.id))).all()
                events_after = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == run.id,
                            AgentRunEvent.event_type == RunEventType.ARTIFACT_PUBLISHED,
                        )
                    )
                ).all()
            assert len(artifacts_after) == 2
            assert len(events_after) == 2

            # 3. 负向校验：/input、/skills、缺失文件、目录、空文件、黑名单后缀全部触发 ModelRetry
            with pytest.raises(ModelRetry, match="/input"):
                await invoke_tool(presenter, ctx, {"paths": ["/input/foo.txt"]})
            with pytest.raises(ModelRetry, match="/skills"):
                await invoke_tool(presenter, ctx, {"paths": ["/skills/demo/SKILL.md"]})
            with pytest.raises(ModelRetry, match="不存在"):
                await invoke_tool(presenter, ctx, {"paths": ["reports/missing.md"]})
            with pytest.raises(ModelRetry, match="目录"):
                await invoke_tool(presenter, ctx, {"paths": ["reports"]})
            with pytest.raises(ModelRetry, match="为空"):
                await invoke_tool(presenter, ctx, {"paths": ["empty.txt"]})
            with pytest.raises(ModelRetry, match="不支持发布的文件格式"):
                await invoke_tool(presenter, ctx, {"paths": ["bad.exe"]})

            # 4. 部分成功 + 部分失败：单文件隔离，不抛异常
            partial = json.loads(await invoke_tool(presenter, ctx, {"paths": ["reports/extra.md", "reports/nope.md"]}))
            assert [item["filename"] for item in partial["published"]] == ["extra.md"]
            assert len(partial["failed"]) == 1
            assert partial["failed"][0]["path"] == "/workspace/reports/nope.md"

            # 5. 只读模式运行调用 present_files_tool 拒绝发布
            async with env.sessions.begin() as db:
                db_run = await db.get(AgentRun, run.id)
                assert db_run is not None
                db_run.workspace_mode = AgentWorkspaceMode.READONLY.value
            with pytest.raises(ModelRetry, match="只读"):
                await invoke_tool(presenter, ctx, {"paths": ["reports/final.md"]})
        finally:
            await manager.aclose()
