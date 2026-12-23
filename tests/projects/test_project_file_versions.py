# -*- coding: utf-8 -*-
"""单人项目工作区文件版本链、回退恢复、运行交付物自动归档与沙箱挂载预算测试。"""

from datetime import timedelta
import json
from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import UserRole
from app.core.enums.run import RunExecutionMode
from app.core.settings import AppSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.project import ProjectFile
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
from app.services.projects.tool_source import ProjectToolSource
from app.services.runtime.contracts import iter_run_context_providers
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import attempt_from_run, create_run
from app.services.tools.bindings import ToolContext, ToolSourceContext
from tests.support.artifacts import presigned_upload_file
from tests.support.models import invoke_tool
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.fixture(autouse=True)
def _register_project_test_plugins() -> None:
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

        # 上传同名文件 v1, v2, v3（预签名上传后绑定至项目）
        v1_art = await presigned_upload_file(env.client, h1, "report.txt", b"version 1 body")
        v1_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [v1_art["id"]], "note": "初稿"},
        )
        assert v1_resp.status_code == 200, v1_resp.text
        v1 = next(item for item in v1_resp.json() if item["artifact_id"] == v1_art["id"])
        assert v1["project_id"] == pid
        assert v1["version_no"] == 1
        assert v1["version_count"] == 1
        assert v1["source_type"] == WorkspaceFileSource.USER_UPLOAD.value
        assert v1["producer_name"]

        v2_art = await presigned_upload_file(env.client, h1, "report.txt", b"version 2 body updated")
        v2_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [v2_art["id"]], "note": "二稿"},
        )
        assert v2_resp.status_code == 200, v2_resp.text
        v2 = next(item for item in v2_resp.json() if item["artifact_id"] == v2_art["id"])
        assert v2["version_no"] == 2
        assert v2["version_count"] == 2

        v3_art = await presigned_upload_file(env.client, h1, "report.txt", b"version 3 final")
        v3_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [v3_art["id"]]},
        )
        assert v3_resp.status_code == 200, v3_resp.text
        v3 = next(item for item in v3_resp.json() if item["artifact_id"] == v3_art["id"])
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

        # 旧路由 /files/{artifact_id}/remove 已下线，且 /delete 与 /versions 仅接受 ProjectFile.id
        legacy_rem = await env.client.post(f"/api/v2/projects/{pid}/files/{v1['artifact_id']}/remove", headers=h1)
        assert legacy_rem.status_code == 404
        by_artifact_del = await env.client.post(f"/api/v2/projects/{pid}/files/{v1['artifact_id']}/delete", headers=h1)
        assert by_artifact_del.status_code == 404
        by_artifact_ver = await env.client.get(f"/api/v2/projects/{pid}/files/{v2['artifact_id']}/versions", headers=h1)
        assert by_artifact_ver.status_code == 404

        # 通过 /files/{file_id}/delete 删除非最新版 v1 -> v2 仍为最新版，version_count 降为 1
        rem_v1 = await env.client.post(f"/api/v2/projects/{pid}/files/{v1['id']}/delete", headers=h1)
        assert rem_v1.status_code == 204
        after_rem_v1 = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        assert len(after_rem_v1) == 1
        assert after_rem_v1[0]["id"] == v2["id"]
        assert after_rem_v1[0]["version_count"] == 1

        # 重新归档曾被移除的 v3 artifact_id -> 保留历史已移除记录并新建 v4 版本行，重新锁定保留期
        rebind = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [v3["artifact_id"]], "note": "恢复定稿"},
        )
        assert rebind.status_code == 200, rebind.text
        restored = rebind.json()[0]
        assert restored["id"] != v3["id"]
        assert restored["artifact_id"] == v3["artifact_id"]
        assert restored["version_no"] == 4
        assert restored["version_count"] == 2
        async with env.sessions() as db:
            old_v3_row = await db.get(ProjectFile, v3["id"])
            new_v4_row = await db.get(ProjectFile, restored["id"])
            assert old_v3_row is not None and old_v3_row.removed_at is not None
            assert old_v3_row.is_latest is False and old_v3_row.version_no == 3
            assert new_v4_row is not None and new_v4_row.removed_at is None
            assert new_v4_row.is_latest is True and new_v4_row.version_no == 4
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
            main_attempt = attempt_from_run(claimed)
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
            claimed_child = await claim_run(db, child_run_id)
            child_attempt = attempt_from_run(claimed_child)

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
        # 先完成同步子运行（父运行尚未终态，子运行交付物将在父运行完成时一并归档）
        async with env.sessions.begin() as db:
            await complete_run(db, child_run_id, child_attempt, final_text="子任务草稿完成。")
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
            await complete_run(db, main_run_id, main_attempt, final_text="报告已生成。")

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
        assert by_name["metrics.csv"]["run_id"] == child_run_id

        # 校验版本链包含子运行 v1 与主运行 v2，并保留各自真实的 source_run.id
        summary_versions = (await env.client.get(f"/api/v2/projects/{pid}/files/{by_name['summary.md']['id']}/versions", headers=h1)).json()
        assert [item["artifact_id"] for item in summary_versions] == [child_summary_id, main_summary_id]
        assert [item["run_id"] for item in summary_versions] == [child_run_id, main_run_id]

        # 校验自动归档锁定保留期，且内部文件未被锁定
        async with env.sessions() as db:
            main_summary = await db.get(Artifact, main_summary_id)
            child_csv = await db.get(Artifact, child_csv_id)
            internal = await db.get(Artifact, internal_id)
            assert main_summary is not None and main_summary.expires_at is None
            assert child_csv is not None and child_csv.expires_at is None
            assert internal is not None and internal.expires_at is not None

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

        # 创建一个带真实 automation_id 的项目主运行并完成，验证自动归档不受容量上限阻断且标记为 automation_generated
        from app.models.automation import Automation

        auto_rule_id = str(uuid4())
        async with env.sessions.begin() as db:
            db.add(
                Automation(
                    id=auto_rule_id,
                    owner_id=1,
                    project_id=pid,
                    name="定时产出日报",
                    prompt="定时产出日报",
                    trigger_type="interval",
                    trigger_config={"every_minutes": 60},
                )
            )
            await db.flush()
            auto_run = await create_run(
                db,
                owner_id=1,
                project_id=pid,
                automation_id=auto_rule_id,
                agent_id=None,
                model_id=1,
                input_text="定时产出日报",
                request_key=str(uuid4()),
            )
            claimed = await claim_run(db, auto_run.id)
            auto_run_id = auto_run.id
            auto_attempt = attempt_from_run(claimed)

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
            await complete_run(db, auto_run_id, auto_attempt, final_text="定时日报已完成。")

        files = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        auto_file = next(item for item in files if item["filename"] == "daily_report.md")
        assert auto_file["artifact_id"] == auto_deliverable_id
        assert auto_file["source_type"] == WorkspaceFileSource.AUTOMATION_GENERATED.value
        assert auto_file["run_id"] == auto_run_id

        # 校验 load_project_active_artifact_ids 按最新优先返回全部活跃最新版本
        async with env.sessions() as db:
            all_active = await load_project_active_artifact_ids(db, pid, 1)
            assert all_active[0] == auto_deliverable_id
            assert set(all_active) == {auto_deliverable_id, old_big_id}


@pytest.mark.anyio
async def test_rebind_and_pin_older_active_version_promotes_to_latest(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-rebind-older.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        pid = (await env.client.post("/api/v2/projects", headers=h1, json={"name": "旧版本晋升项目"})).json()["id"]

        v1_art = await presigned_upload_file(env.client, h1, "spec.md", b"v1 content")
        v1 = next(
            item
            for item in (
                await env.client.post(
                    f"/api/v2/projects/{pid}/files",
                    headers=h1,
                    json={"artifact_ids": [v1_art["id"]], "note": "初版"},
                )
            ).json()
            if item["artifact_id"] == v1_art["id"]
        )
        v2_art = await presigned_upload_file(env.client, h1, "spec.md", b"v2 content")
        v2 = next(
            item
            for item in (
                await env.client.post(
                    f"/api/v2/projects/{pid}/files",
                    headers=h1,
                    json={"artifact_ids": [v2_art["id"]], "note": "二版"},
                )
            ).json()
            if item["artifact_id"] == v2_art["id"]
        )
        assert v2["version_no"] == 2

        # 1) 通过绑定接口重新绑定旧活跃版本 v1 -> 晋升为最新并递增版本号至 v3，同时降级 v2
        rebind_resp = await env.client.post(
            f"/api/v2/projects/{pid}/files",
            headers=h1,
            json={"artifact_ids": [v1["artifact_id"]], "note": "回切初版"},
        )
        assert rebind_resp.status_code == 200, rebind_resp.text
        promoted = rebind_resp.json()[0]
        assert promoted["id"] == v1["id"]
        assert promoted["artifact_id"] == v1["artifact_id"]
        assert promoted["version_no"] == 3
        assert promoted["version_count"] == 2
        assert promoted["note"] == "回切初版"
        async with env.sessions() as db:
            v1_row = await db.get(ProjectFile, v1["id"])
            v2_row = await db.get(ProjectFile, v2["id"])
            assert v1_row is not None and v1_row.is_latest is True and v1_row.version_no == 3
            assert v2_row is not None and v2_row.is_latest is False and v2_row.version_no == 2

        # 2) 通过 pin_project_file 工具固定旧活跃版本 v2 -> 晋升为 v4 且返回非空 file_id / version_no
        sid = (await env.client.post("/api/v2/sessions", headers=h1, json={"title": "工具固定会话", "project_id": pid})).json()["id"]
        run_resp = await env.client.post(
            f"/api/v2/sessions/{sid}/runs",
            headers={**h1, "Idempotency-Key": str(uuid4())},
            json={"input_text": "固定二版", "artifact_ids": [v2["artifact_id"]]},
        )
        assert run_resp.status_code == 201, run_resp.text
        run_id = run_resp.json()["id"]

        from app.services.runtime.attempts import claim_run

        async with env.sessions.begin() as db:
            claimed = await claim_run(db, run_id, worker_id="test-worker")
            assert claimed is not None and claimed.lease_token
            lease_token = claimed.lease_token

        async with env.sessions() as db:
            run_row = await db.get(AgentRun, run_id)
            model = await db.get(ModelCatalog, 1)
            assert run_row is not None and model is not None
            specs = await ProjectToolSource().specs(
                db,
                run_row,
                context=ToolSourceContext(sessions=env.sessions, model=model, settings=AppSettings()),
            )
        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=run_id,
            owner_id=1,
            lease_token=lease_token,
            settings=AppSettings(),
        )
        assert specs[1].factory is not None
        pin_tool = specs[1].factory(tool_ctx)
        pin_res = json.loads(
            await invoke_tool(
                pin_tool,
                tool_ctx,
                {"artifact_id": v2["artifact_id"], "note": "工具重新固定二版"},
            )
        )
        assert pin_res["file_id"] == v2["id"]
        assert pin_res["version_no"] == 4
        assert pin_res["artifact_id"] == v2["artifact_id"]
        assert pin_res["note"] == "工具重新固定二版"


@pytest.mark.anyio
async def test_background_subagent_completion_after_parent_archives_deliverable(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="projects-bg-subagent.db",
        users=(TestUserSpec(id=1, username="p-owner", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        h1 = env.auth("p-owner")
        specialist_id = (
            await env.client.post(
                "/api/v2/agents",
                headers=h1,
                json={"name": "后台研究员", "system_prompt": "后台深度调研", "default_model_id": 1},
            )
        ).json()["id"]
        pid = (await env.client.post("/api/v2/projects", headers=h1, json={"name": "后台归档项目"})).json()["id"]
        sid = (await env.client.post("/api/v2/sessions", headers=h1, json={"title": "后台委派会话", "project_id": pid})).json()["id"]
        main_run_id = (
            await env.client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**h1, "Idempotency-Key": str(uuid4())},
                json={"input_text": "启动后台调研"},
            )
        ).json()["id"]

        async with env.sessions.begin() as db:
            claimed_main = await claim_run(db, main_run_id)
            main_attempt = attempt_from_run(claimed_main)
            bg_child = await create_run(
                db,
                owner_id=1,
                session_id=sid,
                parent_run_id=main_run_id,
                agent_id=specialist_id,
                model_id=1,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                input_text="后台生成研报",
                request_key=str(uuid4()),
            )
            bg_child_id = bg_child.id
            await complete_run(db, main_run_id, main_attempt, final_text="已派发后台任务。")

        # 后台子运行在父运行进入终态之后完成并产出 DELIVERABLE 产物
        bg_deliverable_id = await _seed_artifact(
            env.sessions,
            tmp_path,
            owner_id=1,
            filename="deep_research.md",
            content=b"# Deep Research Report",
            media_type="text/markdown",
            state=ArtifactState.PENDING,
            visibility=ArtifactVisibility.DELIVERABLE,
            run_id=bg_child_id,
        )
        async with env.sessions.begin() as db:
            claimed_bg = await claim_run(db, bg_child_id)
            await complete_run(db, bg_child_id, attempt_from_run(claimed_bg), final_text="后台研报已完成。")

        files = (await env.client.get(f"/api/v2/projects/{pid}/files", headers=h1)).json()
        assert len(files) == 1
        archived = files[0]
        assert archived["artifact_id"] == bg_deliverable_id
        assert archived["filename"] == "deep_research.md"
        assert archived["run_id"] == bg_child_id
        assert archived["producer_agent_id"] == specialist_id
        assert archived["producer_name"] == "后台研究员"
        assert archived["source_type"] == WorkspaceFileSource.AGENT_GENERATED.value
        async with env.sessions() as db:
            art = await db.get(Artifact, bg_deliverable_id)
            assert art is not None and art.expires_at is None
