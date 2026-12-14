# -*- coding: utf-8 -*-
"""单人项目工作区文件版本链、回退恢复、运行交付物自动归档与沙箱挂载预算测试。"""

from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import UserRole
from app.core.enums.run import RunExecutionMode
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.artifacts.blob import commit_temp_blob
from app.services.artifacts.store import register_artifact_plugins
from app.services.projects.files import (
    archive_artifact_to_project,
    bind_project_files,
    load_project_active_artifact_ids,
)
from app.services.projects.hooks import register_project_plugins
from app.services.runs.hooks import iter_run_context_providers
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from tests.support.v2 import TestUserSpec, v2_test_env

register_artifact_plugins()
register_project_plugins()


async def _seed_artifact(
    sessions,
    tmp_path: Path,
    *,
    owner_id: int,
    filename: str,
    content: bytes,
    media_type: str = "text/plain",
    source: ArtifactOrigin = ArtifactOrigin.GENERATED,
    state: ArtifactState = ArtifactState.READY,
    visibility: ArtifactVisibility = ArtifactVisibility.DELIVERABLE,
    run_id: str | None = None,
) -> str:
    artifact_id = str(uuid4())
    storage_key = uuid4().hex
    tmp_file = tmp_path / f"{storage_key}.bin"
    tmp_file.write_bytes(content)
    await commit_temp_blob(tmp_file, storage_key)
    async with sessions.begin() as db:
        db.add(
            Artifact(
                id=artifact_id,
                owner_id=owner_id,
                run_id=run_id,
                filename=filename,
                media_type=media_type,
                byte_size=len(content),
                sha256="a" * 64,
                storage_key=storage_key,
                source=source,
                visibility=visibility.value,
                state=state,
                is_deleted=0,
                status=1,
                expires_at=shanghai_now(naive=True) + timedelta(days=7),
            )
        )
    return artifact_id


@pytest.mark.anyio
async def test_project_file_version_chain_rollback_rearchive_and_byte_budget(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-file-versions.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        pid = (await env.client.post("/api/v2/projects", headers=h1, json={"name": "版本链项目"})).json()["id"]

        # 上传同名文件 v1, v2, v3
        v1_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files/upload",
            headers=h1,
            files=[("files", ("report.txt", b"version 1 body", "text/plain"))],
            data={"note": "初稿"},
        )
        assert v1_resp.status_code == 201, v1_resp.text
        v1 = v1_resp.json()[0]
        assert v1["project_id"] == pid
        assert v1["version_no"] == 1
        assert v1["version_count"] == 1
        assert v1["source_type"] == WorkspaceFileSource.USER_UPLOAD.value
        assert v1["producer_name"]

        v2_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files/upload",
            headers=h1,
            files=[("files", ("report.txt", b"version 2 body updated", "text/plain"))],
            data={"note": "二稿"},
        )
        assert v2_resp.status_code == 201, v2_resp.text
        v2 = v2_resp.json()[0]
        assert v2["version_no"] == 2
        assert v2["version_count"] == 2

        v3_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files/upload",
            headers=h1,
            files=[("files", ("report.txt", b"version 3 final", "text/plain"))],
        )
        assert v3_resp.status_code == 201, v3_resp.text
        v3 = v3_resp.json()[0]
        assert v3["version_no"] == 3
        assert v3["version_count"] == 3

        # 列表仅返回最新版，且项目详情 file_count 统计 is_latest=True 活跃文件数
        listed = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        assert len(listed) == 1
        assert listed[0]["id"] == v3["id"]
        assert listed[0]["version_no"] == 3
        assert listed[0]["version_count"] == 3

        detail = (await env.client.get(f"/api/v2/projects/{pid}", headers=h1)).json()
        assert detail["file_count"] == 1

        # 历史版本链接口返回 v1..v3
        versions_resp = await env.client.get(f"/api/v2/projects/{pid}/files/{v3['id']}/versions", headers=h1)
        assert versions_resp.status_code == 200, versions_resp.text
        versions = versions_resp.json()
        assert [item["version_no"] for item in versions] == [1, 2, 3]
        assert [item["artifact_id"] for item in versions] == [v1["artifact_id"], v2["artifact_id"], v3["artifact_id"]]
        assert all(item["version_count"] == 3 for item in versions)

        # 通过 /files/{file_id}/delete 删除最新版 v3 -> 自动回退 v2 为最新版，且释放 v3 保留期
        del_v3 = await env.client.post(f"/api/v2/projects/{pid}/files/{v3['id']}/delete", headers=h1)
        assert del_v3.status_code == 204
        after_del_v3 = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        assert len(after_del_v3) == 1
        assert after_del_v3[0]["id"] == v2["id"]
        assert after_del_v3[0]["version_no"] == 2
        assert after_del_v3[0]["version_count"] == 2
        async with env.sessions() as db:
            art_v3 = await db.get(Artifact, v3["artifact_id"])
            art_v2 = await db.get(Artifact, v2["artifact_id"])
            assert art_v3 is not None and art_v3.expires_at is not None
            assert art_v2 is not None and art_v2.expires_at is None

        # 通过旧路由 /files/{artifact_id}/remove 删除非最新版 v1 -> v2 仍为最新版，version_count 降为 1
        rem_v1 = await env.client.post(f"/api/v2/projects/{pid}/files/{v1['artifact_id']}/remove", headers=h1)
        assert rem_v1.status_code == 204
        after_rem_v1 = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        assert len(after_rem_v1) == 1
        assert after_rem_v1[0]["id"] == v2["id"]
        assert after_rem_v1[0]["version_count"] == 1

        # 重新归档曾被移除的 v3 artifact_id -> 恢复为最新版本并递增版本号至 v4，重新锁定保留期
        rebind = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [v3["artifact_id"]], "note": "恢复定稿"},
        )
        assert rebind.status_code == 200, rebind.text
        restored = rebind.json()[0]
        assert restored["id"] == v3["id"]
        assert restored["version_no"] == 4
        assert restored["version_count"] == 2
        async with env.sessions() as db:
            art_v3_again = await db.get(Artifact, v3["artifact_id"])
            assert art_v3_again is not None and art_v3_again.expires_at is None

        # 绑定校验按 is_latest 总字节数触发 409
        big_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="huge.txt",
            content=b"x" * 200,
            source=ArtifactOrigin.UPLOAD,
        )
        async with env.sessions() as db:
            with pytest.raises(Exception) as exc_info:
                await bind_project_files(
                    db,
                    pid,
                    1,
                    artifact_ids=[big_id],
                    max_input_bytes=100,
                    commit=False,
                )
            assert getattr(exc_info.value, "status_code", None) == 409


@pytest.mark.anyio
async def test_project_run_completion_auto_archives_deliverables_and_context(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-auto-archive.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        agent_resp = await env.client.post(
            "/api/v2/agents",
            headers=h1,
            json={"name": "分析专家", "system_prompt": "产出分析报告", "default_model_id": 1},
        )
        assert agent_resp.status_code == 201
        specialist_id = agent_resp.json()["id"]

        proj_resp = await env.client.post(
            "/api/v2/projects",
            headers=h1,
            json={"name": "交付归档项目", "default_agent_id": specialist_id},
        )
        assert proj_resp.status_code == 201
        pid = proj_resp.json()["id"]

        sess_resp = await env.client.post(
            "/api/v2/sessions",
            headers=h1,
            json={"title": "自动归档会话", "project_id": pid},
        )
        assert sess_resp.status_code == 201
        sid = sess_resp.json()["id"]

        run_resp = await env.client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "生成分析报告"},
        )
        assert run_resp.status_code == 201
        main_run_id = run_resp.json()["id"]

        # 创建同步子运行并认领主运行
        async with env.sessions.begin() as db:
            claimed = await claim_run(db, main_run_id)
            lease_token = claimed.lease_token
            assert lease_token is not None
            child_run = await create_run(
                db,
                owner_id=1,
                session_id=sid,
                parent_run_id=main_run_id,
                agent_id=specialist_id,
                model_id=1,
                execution_mode=RunExecutionMode.SYNC.value,
                input_text="子任务生成草稿",
                request_key=str(uuid4()),
            )
            child_run_id = child_run.id

        # 子运行产出 READY 交付物（同名草稿 + 独立数据表）
        child_summary_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="summary.md",
            content=b"# Draft from child",
            media_type="text/markdown",
            state=ArtifactState.READY,
            visibility=ArtifactVisibility.DELIVERABLE,
            run_id=child_run_id,
        )
        child_csv_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="metrics.csv",
            content=b"a,b\n1,2\n",
            media_type="text/csv",
            state=ArtifactState.READY,
            visibility=ArtifactVisibility.DELIVERABLE,
            run_id=child_run_id,
        )
        # 主运行产出 PENDING 交付物（complete_run 先晋升为 READY 再由项目钩子归档为 v2）与 INTERNAL 文件（不归档）
        main_summary_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="summary.md",
            content=b"# Final from main",
            media_type="text/markdown",
            state=ArtifactState.PENDING,
            visibility=ArtifactVisibility.DELIVERABLE,
            run_id=main_run_id,
        )
        internal_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="internal_scratch.txt",
            content=b"internal only",
            state=ArtifactState.PENDING,
            visibility=ArtifactVisibility.INTERNAL,
            run_id=main_run_id,
        )

        async with env.sessions.begin() as db:
            await complete_run(db, main_run_id, lease_token, final_text="报告已生成。")

        # 校验归档结果：summary.md 为 v2（v1 子运行 + v2 主运行），metrics.csv 为 v1，internal_scratch.txt 不归档
        files = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        by_name = {item["filename"]: item for item in files}
        assert set(by_name) == {"summary.md", "metrics.csv"}
        assert by_name["summary.md"]["artifact_id"] == main_summary_id
        assert by_name["summary.md"]["version_no"] == 2
        assert by_name["summary.md"]["version_count"] == 2
        assert by_name["summary.md"]["source_type"] == WorkspaceFileSource.AGENT_GENERATED.value
        assert by_name["summary.md"]["producer_agent_id"] == specialist_id
        assert by_name["summary.md"]["producer_name"] == "分析专家"
        assert by_name["summary.md"]["run_id"] == main_run_id

        assert by_name["metrics.csv"]["artifact_id"] == child_csv_id
        assert by_name["metrics.csv"]["version_no"] == 1
        assert by_name["metrics.csv"]["source_type"] == WorkspaceFileSource.AGENT_GENERATED.value

        # 校验版本链包含子运行 v1 与主运行 v2
        summary_versions = (
            await env.client.get(f"/api/v2/projects/{pid}/files/{by_name['summary.md']['id']}/versions", headers=h1)
        ).json()
        assert [item["artifact_id"] for item in summary_versions] == [child_summary_id, main_summary_id]

        # 校验自动归档锁定保留期，且内部文件未被锁定
        async with env.sessions() as db:
            assert (await db.get(Artifact, main_summary_id)).expires_at is None
            assert (await db.get(Artifact, child_csv_id)).expires_at is None
            assert (await db.get(Artifact, internal_id)).expires_at is not None

            # 校验 RunContextProvider 注入版本与来源信息
            run_row = await db.get(AgentRun, main_run_id)
            model = await db.get(ModelCatalog, 1)
            assert run_row is not None and model is not None
            ctx_items = [
                doc.content
                for provider in iter_run_context_providers()
                for contrib in await provider(db, run_row, catalog_model=model, resume=False)
                for doc in contrib.documents
                if doc.source == "project_files"
            ]
            assert ctx_items
            assert "版本=v2 | 来源=分析专家" in ctx_items[0]


@pytest.mark.anyio
async def test_automation_run_auto_archives_without_capacity_failure_and_mount_budget(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-automation-archive.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        pid = (await env.client.post("/api/v2/projects", headers=h1, json={"name": "自动化交付项目"})).json()["id"]

        # 预先归档一个较大文件
        old_big_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="old_big.txt",
            content=b"a" * 500,
            source=ArtifactOrigin.UPLOAD,
        )
        async with env.sessions.begin() as db:
            await archive_artifact_to_project(
                db,
                project_id=pid,
                owner_id=1,
                artifact_id=old_big_id,
                filename="old_big.txt",
                media_type="text/plain",
                byte_size=500,
                source_type=WorkspaceFileSource.USER_UPLOAD,
            )

        # 创建一个带 automation_id 的项目主运行并完成，验证自动归档不受容量上限阻断且标记为 automation_generated
        async with env.sessions.begin() as db:
            auto_run = await create_run(
                db,
                owner_id=1,
                project_id=pid,
                automation_id=str(uuid4()),
                agent_id=None,
                model_id=1,
                input_text="定时产出日报",
                request_key=str(uuid4()),
            )
            claimed = await claim_run(db, auto_run.id)
            auto_run_id = auto_run.id
            lease_token = claimed.lease_token
            assert lease_token is not None

        auto_deliverable_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="daily_report.md",
            content=b"b" * 300,
            media_type="text/markdown",
            state=ArtifactState.PENDING,
            visibility=ArtifactVisibility.DELIVERABLE,
            run_id=auto_run_id,
        )

        async with env.sessions.begin() as db:
            await complete_run(db, auto_run_id, lease_token, final_text="定时日报已完成。")

        files = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        auto_file = next(item for item in files if item["filename"] == "daily_report.md")
        assert auto_file["artifact_id"] == auto_deliverable_id
        assert auto_file["source_type"] == WorkspaceFileSource.AUTOMATION_GENERATED.value
        assert auto_file["run_id"] == auto_run_id

        # 校验 load_project_active_artifact_ids 按最新优先并按预算裁剪（预算 400 仅选最新的 300B 日报）
        async with env.sessions() as db:
            budgeted = await load_project_active_artifact_ids(db, pid, 1, max_input_bytes=400)
            assert budgeted == [auto_deliverable_id]
            all_active = await load_project_active_artifact_ids(db, pid, 1)
            assert all_active[0] == auto_deliverable_id
            assert set(all_active) == {auto_deliverable_id, old_big_id}
