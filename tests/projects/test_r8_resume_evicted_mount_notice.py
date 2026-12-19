# -*- coding: utf-8 -*-
"""R8 验收测试：10 MiB 挂载预算下，恢复态（resume=True）新增必选附件挤出旧项目/空间文件时，向模型显式提示旧文件已从 /input 卸载。"""

from __future__ import annotations

from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.space import SpaceFileSource, SpaceMemberRole
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRunMessage
from app.models.space import CollabFile, CollabSpace, CollabSpaceMember
from app.models.tenant import Tenant, TenantMember
from app.schemas.project import ProjectCreateIn
from app.services.artifacts.access import resolve_sandbox_input_artifacts
from app.services.projects.files import bind_project_files
from app.services.projects.hooks import (
    _project_run_context_provider,
    get_project_max_input_bytes,
    register_project_plugins,
    set_project_max_input_bytes,
)
from app.services.projects.service import create_project
from app.services.runtime.lifecycle import create_run
from app.services.spaces.hooks import (
    _space_run_context_provider,
    get_space_max_input_bytes,
    register_space_plugins,
    set_space_max_input_bytes,
)
from tests.support.v2 import create_test_sqlite_engine

_TEN_MIB = 10 * 1024 * 1024


@pytest.mark.slow
@pytest.mark.anyio
async def test_r8_resume_mandatory_attachment_evicts_old_project_and_space_files_with_explicit_notice(
    tmp_path: Path,
) -> None:
    """10 MiB 上限下：
    1) 项目工作区原有 6 MiB 共享参考文件 old_project_spec.pdf 初始已挂载至 /input；
       挂起恢复时本轮新增 7 MiB 必选附件 urgent_input.bin 占满预算将其挤出 ->
       resolve_sandbox_input_artifacts 仅挂载 urgent_input.bin，且 resume=True 增量上下文显式提示 old_project_spec.pdf 已从 /input 卸载！
    2) 协作空间原有 6 MiB 共享文件 old_space_brief.pdf 同样在恢复态被 7 MiB 必选附件挤出 ->
       resolve_sandbox_input_artifacts 仅挂载必选附件，且 resume=True 增量上下文显式提示 old_space_brief.pdf 已从 /input 卸载！
    """
    engine = create_test_sqlite_engine(tmp_path / "r8-eviction.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    prev_proj_budget = get_project_max_input_bytes()
    prev_space_budget = get_space_max_input_bytes()

    try:
        register_project_plugins(max_input_bytes=_TEN_MIB)
        register_space_plugins(max_input_bytes=_TEN_MIB)
        set_project_max_input_bytes(_TEN_MIB)
        set_space_max_input_bytes(_TEN_MIB)

        now = shanghai_now(naive=True)
        old_ts = now - timedelta(minutes=10)

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Tenant(id=1, slug="default", name="Default"))
                db.add(Admin(id=1, username="tester", password="x", role="admin"))
                db.add(TenantMember(tenant_id=1, user_id=1))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))

                # 6 MiB 旧项目文件、6 MiB 旧空间文件、7 MiB 必选附件（6 + 7 = 13 MiB > 10 MiB）
                old_proj_art = Artifact(
                    id="art-old-proj",
                    tenant_id=1,
                    owner_id=1,
                    filename="old_project_spec.pdf",
                    media_type="application/pdf",
                    byte_size=6 * 1024 * 1024,
                    sha256="a" * 64,
                    storage_key="k-old-proj",
                    source=ArtifactOrigin.UPLOAD,
                    state=ArtifactState.READY,
                    visibility=ArtifactVisibility.DELIVERABLE,
                    create_time=old_ts,
                    update_time=old_ts,
                )
                old_space_art = Artifact(
                    id="art-old-space",
                    tenant_id=1,
                    owner_id=1,
                    filename="old_space_brief.pdf",
                    media_type="application/pdf",
                    byte_size=6 * 1024 * 1024,
                    sha256="b" * 64,
                    storage_key="k-old-space",
                    source=ArtifactOrigin.UPLOAD,
                    state=ArtifactState.READY,
                    visibility=ArtifactVisibility.DELIVERABLE,
                    create_time=old_ts,
                    update_time=old_ts,
                )
                mandatory_proj_art = Artifact(
                    id="art-mandatory-proj",
                    tenant_id=1,
                    owner_id=1,
                    filename="urgent_input.bin",
                    media_type="application/octet-stream",
                    byte_size=7 * 1024 * 1024,
                    sha256="c" * 64,
                    storage_key="k-mandatory-proj",
                    source=ArtifactOrigin.UPLOAD,
                    state=ArtifactState.READY,
                    visibility=ArtifactVisibility.DELIVERABLE,
                    create_time=now,
                    update_time=now,
                )
                mandatory_space_art = Artifact(
                    id="art-mandatory-space",
                    tenant_id=1,
                    owner_id=1,
                    filename="urgent_space_input.bin",
                    media_type="application/octet-stream",
                    byte_size=7 * 1024 * 1024,
                    sha256="d" * 64,
                    storage_key="k-mandatory-space",
                    source=ArtifactOrigin.UPLOAD,
                    state=ArtifactState.READY,
                    visibility=ArtifactVisibility.DELIVERABLE,
                    create_time=now,
                    update_time=now,
                )
                db.add_all([old_proj_art, old_space_art, mandatory_proj_art, mandatory_space_art])

            # 1) 项目工作区 + 绑定旧 6 MiB 文件（早于 run.create_time）
            async with sessions() as db:
                project = await create_project(db, ProjectCreateIn(name="预算项目"), 1)
                bound = await bind_project_files(
                    db,
                    project.id,
                    1,
                    artifact_ids=[old_proj_art.id],
                    max_input_bytes=_TEN_MIB,
                )
                assert len(bound) == 1

            async with sessions.begin() as db:
                # 回拨项目文件时间戳使其早于 run.create_time（模拟恢复前早已挂载的旧文件）
                from sqlalchemy import update
                from app.models.project import ProjectFile

                await db.execute(
                    update(ProjectFile)
                    .where(ProjectFile.project_id == project.id)
                    .values(create_time=old_ts, update_time=old_ts)
                )

                proj_run = await create_run(
                    db,
                    1,
                    input_text="initial",
                    agent_id=1,
                    project_id=project.id,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                )
                proj_run.create_time = now

                # 2) 协作空间 + 旧 6 MiB 空间文件（早于 run.create_time）
                space = CollabSpace(id="sp-r8", tenant_id=1, title="预算空间", owner_id=1)
                db.add(space)
                db.add(
                    CollabSpaceMember(
                        tenant_id=1,
                        space_id=space.id,
                        user_id=1,
                        role=SpaceMemberRole.OWNER.value,
                    )
                )
                db.add(
                    CollabFile(
                        id="sf-old-1",
                        tenant_id=1,
                        space_id=space.id,
                        artifact_id=old_space_art.id,
                        filename=old_space_art.filename,
                        media_type=old_space_art.media_type,
                        byte_size=old_space_art.byte_size,
                        source_type=SpaceFileSource.USER_UPLOAD.value,
                        producer_user_id=1,
                        version_no=1,
                        is_latest=True,
                        create_time=old_ts,
                        update_time=old_ts,
                    )
                )
                space_run = await create_run(
                    db,
                    1,
                    input_text="space initial",
                    agent_id=1,
                    space_id=space.id,
                    triggered_by_user_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                )
                space_run.create_time = now

            # 初始态（尚无 7 MiB 必选附件）：旧 6 MiB 项目文件与旧 6 MiB 空间文件均正常挂载
            init_proj_mounts = await resolve_sandbox_input_artifacts(sessions, proj_run, max_input_bytes=_TEN_MIB)
            assert [fname for fname, _ in init_proj_mounts] == ["old_project_spec.pdf"]
            init_space_mounts = await resolve_sandbox_input_artifacts(sessions, space_run, max_input_bytes=_TEN_MIB)
            assert [fname for fname, _ in init_space_mounts] == ["old_space_brief.pdf"]

            # 模拟恢复态新增 7 MiB 必选附件到运行消息，挤出旧 6 MiB 可选文件
            async with sessions.begin() as db:
                from sqlalchemy import select

                p_msg = await db.scalar(
                    select(AgentRunMessage).where(
                        AgentRunMessage.run_id == proj_run.id,
                        AgentRunMessage.role == MessageRole.USER,
                    )
                )
                s_msg = await db.scalar(
                    select(AgentRunMessage).where(
                        AgentRunMessage.run_id == space_run.id,
                        AgentRunMessage.role == MessageRole.USER,
                    )
                )
                assert p_msg is not None and s_msg is not None
                db.add(
                    AgentMessageAttachment(
                        message_id=p_msg.id,
                        artifact_id=mandatory_proj_art.id,
                        filename=mandatory_proj_art.filename,
                        media_type=mandatory_proj_art.media_type,
                        byte_size=mandatory_proj_art.byte_size,
                        position=0,
                    )
                )
                db.add(
                    AgentMessageAttachment(
                        message_id=s_msg.id,
                        artifact_id=mandatory_space_art.id,
                        filename=mandatory_space_art.filename,
                        media_type=mandatory_space_art.media_type,
                        byte_size=mandatory_space_art.byte_size,
                        position=0,
                    )
                )

            # 实际挂载：旧 6 MiB 文件均已被挤出，仅剩 7 MiB 必选附件
            resumed_proj_mounts = await resolve_sandbox_input_artifacts(sessions, proj_run, max_input_bytes=_TEN_MIB)
            assert [fname for fname, _ in resumed_proj_mounts] == ["urgent_input.bin"]
            resumed_space_mounts = await resolve_sandbox_input_artifacts(sessions, space_run, max_input_bytes=_TEN_MIB)
            assert [fname for fname, _ in resumed_space_mounts] == ["urgent_space_input.bin"]

            # 恢复态上下文贡献必须显式告知模型旧文件已从 /input 卸载（绝不静默返回空）
            async with sessions() as db:
                proj_contribs = await _project_run_context_provider(db, proj_run, catalog_model=None, resume=True)
                space_contribs = await _space_run_context_provider(db, space_run, catalog_model=None, resume=True)

            proj_unmounted_docs = [
                doc
                for contrib in proj_contribs
                for doc in contrib.documents
                if doc.source == "project_files_unmounted_delta"
            ]
            assert len(proj_unmounted_docs) == 1
            assert "old_project_spec.pdf" in proj_unmounted_docs[0].content
            assert "已从 /input 卸载" in proj_unmounted_docs[0].content

            space_unmounted_docs = [
                doc
                for contrib in space_contribs
                for doc in contrib.documents
                if doc.source == "collab_space_files_unmounted_delta"
            ]
            assert len(space_unmounted_docs) == 1
            assert "old_space_brief.pdf" in space_unmounted_docs[0].content
            assert "已从 /input 卸载" in space_unmounted_docs[0].content
    finally:
        set_project_max_input_bytes(prev_proj_budget)
        set_space_max_input_bytes(prev_space_budget)
        await engine.dispose()
