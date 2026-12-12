# -*- coding: utf-8 -*-
"""Turn 级交付聚合、产物可见性分层、同轮暂存快照自动刷新与会话文件总览测试。"""

from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.models.artifact import Artifact
from app.services.artifacts.blob import storage_path
from app.services.artifacts.store import stage_generated_artifact, sync_pending_workspace_artifacts
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from tests.support.models import seed_model
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="deliv-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="deliv-owner", role=UserRole.USER),
    TestUserSpec(id=3, username="deliv-other", role=UserRole.USER),
)


def _seed_model(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="openai-local",
        external_id="qwen3:8b",
        display_name="Primary Chat",
        creator_id=1,
    )


def _env(tmp_path: Path):
    return v2_test_env(
        tmp_path,
        db_name="turn-deliverables.db",
        users=_USERS,
        seed=_seed_model,
        seed_default_agent=True,
    )


@pytest.mark.anyio
async def test_turn_deliverable_aggregation_visibility_supersede_and_session_files(tmp_path: Path) -> None:
    async with _env(tmp_path) as env:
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
async def test_same_turn_edit_auto_refreshes_pending_staged_snapshot(tmp_path: Path) -> None:
    async with _env(tmp_path) as env:
        client = env.client
        owner_headers = env.auth("deliv-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "同轮快照一致性"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "生成计划"},
        )
        assert run_resp.status_code == 201
        run_id = run_resp.json()["id"]

        async with env.sessions.begin() as db:
            run = await claim_run(db, run_id)
            assert run.lease_token is not None
            lease = run.lease_token

        root = tmp_path / "blobs"
        v1 = b"# Plan v1\nInitial draft content."
        staged = await stage_generated_artifact(
            env.sessions,
            run_id,
            2,
            lease,
            "plan.md",
            v1,
            root,
            replace_pending=True,
            visibility=ArtifactVisibility.DELIVERABLE,
            source_path="plan.md",
        )
        assert staged.state == ArtifactState.PENDING
        assert staged.byte_size == len(v1)
        assert staged.source_path == "plan.md"

        # 模拟同轮内编辑源文件 -> 自动刷新暂存快照，不再留下陈旧字节
        v2 = b"# Plan v2\nRevised final content after review."
        refreshed = await sync_pending_workspace_artifacts(
            env.sessions,
            run_id,
            2,
            lease,
            "plan.md",
            v2,
            root,
        )
        assert refreshed == ["plan.md"]

        async with env.sessions() as db:
            updated = await db.get(Artifact, staged.id)
            assert updated is not None
            assert updated.byte_size == len(v2)
            assert storage_path(root, updated.storage_key).read_bytes() == v2
