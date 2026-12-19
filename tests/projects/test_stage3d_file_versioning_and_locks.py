# -*- coding: utf-8 -*-
"""阶段 3D 验收测试：项目与协作空间统一文件版本演进、全局锁序防死锁、跨域引用计数保留与空间文件一致性。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import hashlib
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunExecutionMode
from app.core.enums.space import SpaceFileSource, SpaceMemberRole
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.project import Project, ProjectFile
from app.models.run import AgentRun
from app.models.space import CollabSpace, CollabSpaceMember
from app.services.artifacts.blob import DEFAULT_BLOB_NAMESPACE, write_bytes_blob
from app.services.artifacts.store import (
    FileVersionEntry,
    compute_effective_latest_bytes,
    plan_file_version_archive,
    plan_file_version_remove,
    prune_artifacts,
)
from app.services.projects.files import bind_project_files, remove_project_file
from app.services.projects.hooks import _project_run_completion_hook, register_project_plugins
from app.services.projects.service import delete_project
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import attempt_from_run, create_run
from app.services.spaces.files import (
    archive_artifact_to_space,
    attach_space_files,
    delete_space_file,
    list_run_scoped_space_artifact_ids,
    list_run_visible_space_files,
    list_space_file_versions,
    list_space_files,
)
from app.services.spaces.hooks import register_space_plugins
from app.services.spaces.service import delete_space
from app.services.spaces.timeline import list_space_runs
from tests.support.s3 import InMemoryS3Client


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    raw = get_config().database_url
    try:
        parsed = make_url(raw)
    except Exception:
        return None
    if not parsed.drivername.startswith("postgresql"):
        return None
    admin_url = parsed.set(database="postgres").render_as_string(hide_password=False)
    test_url = parsed.set(database=db_name).render_as_string(hide_password=False)
    return admin_url, test_url


async def _seed_user(db: AsyncSession, user_id: int, username: str) -> Admin:
    admin = Admin(
        id=user_id,
        username=username,
        password="hashed-password",
        nickname=username,
        status=1,
        is_deleted=0,
    )
    db.add(admin)
    await db.flush()
    return admin


async def _seed_project(db: AsyncSession, owner_id: int, name: str) -> Project:
    now = shanghai_now(naive=True)
    proj = Project(
        id=str(uuid4()),
        owner_id=owner_id,
        name=name,
        instructions="",
        pinned=False,
        archived=False,
        last_activity_at=now,
        version=1,
        status=1,
        is_deleted=0,
    )
    db.add(proj)
    await db.flush()
    return proj


async def _seed_space(db: AsyncSession, owner_id: int, title: str) -> CollabSpace:
    space = CollabSpace(
        id=str(uuid4()),
        owner_id=owner_id,
        title=title,
        context_prompt="",
        last_seq=0,
        archived=False,
        version=1,
        status=1,
        is_deleted=0,
    )
    db.add(space)
    await db.flush()
    db.add(
        CollabSpaceMember(
            space_id=space.id,
            user_id=owner_id,
            role=SpaceMemberRole.OWNER.value,
            last_read_seq=0,
            status=1,
            is_deleted=0,
        )
    )
    await db.flush()
    return space


async def _seed_ready_artifact(
    db: AsyncSession,
    *,
    owner_id: int,
    filename: str,
    content: bytes,
    run_id: str | None = None,
    visibility: ArtifactVisibility = ArtifactVisibility.DELIVERABLE,
    source: ArtifactOrigin = ArtifactOrigin.UPLOAD,
    expires_at=None,
    settings: ArtifactStorageSettings | None = None,
) -> Artifact:
    art_id = str(uuid4())
    storage_key = uuid4().hex
    digest = hashlib.sha256(content).hexdigest()
    if settings is not None:
        await write_bytes_blob(
            storage_key,
            content,
            settings=settings,
            namespace=DEFAULT_BLOB_NAMESPACE,
        )
    art = Artifact(
        id=art_id,
        owner_id=owner_id,
        run_id=run_id,
        source=source,
        visibility=visibility,
        state=ArtifactState.READY,
        filename=filename,
        media_type="text/markdown",
        byte_size=len(content),
        sha256=digest,
        storage_key=storage_key,
        expires_at=expires_at,
        status=1,
        is_deleted=0,
    )
    db.add(art)
    await db.flush()
    return art


def test_shared_file_versioning_and_effective_byte_budget_pure() -> None:
    """纯领域函数：同名版本递增、唯一 latest、移除回退、重复归档幂等、历史提升/恢复与有效字节预算。"""
    entries: list[FileVersionEntry] = []

    # 1) 首次归档 v1
    p1 = plan_file_version_archive(entries, artifact_id="a1", filename="report.md")
    assert p1.action == "insert_new"
    assert p1.next_version_no == 1
    assert p1.demote_ids == ()
    entries.append(FileVersionEntry(id="f1", artifact_id="a1", filename="report.md", version_no=1, is_latest=True, byte_size=100))

    # 2) 重复归档当前最新版 -> 幂等 noop
    p_dup = plan_file_version_archive(entries, artifact_id="a1", filename="report.md")
    assert p_dup.action == "noop"
    assert p_dup.target_id == "f1"
    assert p_dup.next_version_no == 1

    # 3) 同名新产物 -> 降级 f1 并递增 v2
    p2 = plan_file_version_archive(entries, artifact_id="a2", filename="report.md")
    assert p2.action == "insert_new"
    assert p2.next_version_no == 2
    assert p2.demote_ids == ("f1",)
    entries = [
        FileVersionEntry(id="f1", artifact_id="a1", filename="report.md", version_no=1, is_latest=False, byte_size=100),
        FileVersionEntry(id="f2", artifact_id="a2", filename="report.md", version_no=2, is_latest=True, byte_size=180),
    ]

    # 4) 重新提升活跃历史版本 a1 -> promote_existing 为 v3，降级 f2
    p_promote = plan_file_version_archive(entries, artifact_id="a1", filename="report.md")
    assert p_promote.action == "promote_existing"
    assert p_promote.target_id == "f1"
    assert p_promote.demote_ids == ("f2",)
    assert p_promote.next_version_no == 3

    # 5) 移除最新版 f2 -> 回退 f1；移除非最新版 f1 -> 不回退
    assert plan_file_version_remove(entries, target_id="f2") == "f1"
    assert plan_file_version_remove(entries, target_id="f1") is None

    # 6) 移除记录后再归档：空间复用行(restore_existing) vs 项目新建行(insert_new)
    removed_entries = [
        FileVersionEntry(id="f1", artifact_id="a1", filename="report.md", version_no=1, is_latest=True, byte_size=100),
        FileVersionEntry(id="f2", artifact_id="a2", filename="report.md", version_no=2, is_latest=False, byte_size=180, removed=True),
    ]
    p_space_restore = plan_file_version_archive(removed_entries, artifact_id="a2", filename="report.md", reuse_removed_row=True)
    assert p_space_restore.action == "restore_existing"
    assert p_space_restore.target_id == "f2"
    assert p_space_restore.next_version_no == 3
    assert p_space_restore.demote_ids == ("f1",)

    p_proj_rebind = plan_file_version_archive(removed_entries, artifact_id="a2", filename="report.md", reuse_removed_row=False)
    assert p_proj_rebind.action == "insert_new"
    assert p_proj_rebind.target_id is None
    assert p_proj_rebind.next_version_no == 3
    assert p_proj_rebind.demote_ids == ("f1",)

    # 7) 有效字节预算：同名覆盖替换旧体积，新文件名累加
    budget = compute_effective_latest_bytes(
        {"report.md": 100, "data.csv": 50},
        {"report.md": 180, "notes.txt": 20},
    )
    assert budget == 250


@pytest.mark.anyio
async def test_shared_artifact_cross_project_and_space_retention_and_gc(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """多项目 + 协作空间共享同一产物：仅当最后一个持久引用释放后才恢复过期时间，期间 GC 不得回收。"""
    register_project_plugins()
    register_space_plugins()

    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'stage3d_retention.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = ArtifactStorageSettings(
        s3_bucket="test-3d-bucket",
        s3_prefix="stage3d/",
        retention_days=7,
    )
    fake_s3.create_bucket(Bucket=settings.s3_bucket)

    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        async with sessions() as db:
            actor = await _seed_user(db, 1, "alice")
            proj_a = await _seed_project(db, actor.id, "Project A")
            proj_b = await _seed_project(db, actor.id, "Project B")
            space_s = await _seed_space(db, actor.id, "Space S")
            art = await _seed_ready_artifact(
                db,
                owner_id=actor.id,
                filename="shared.md",
                content=b"# shared deliverable\n",
                expires_at=shanghai_now(naive=True) + timedelta(days=3),
                settings=settings,
            )
            art_id = art.id
            storage_key = art.storage_key
            s3_obj_key = f"{settings.s3_prefix}{storage_key}"
            await db.commit()

        # 1) 绑定到 Project A、Project B，并归档到 Space S -> expires_at 应置 None
        async with sessions() as db:
            a_files = await bind_project_files(db, proj_a.id, actor.id, artifact_ids=[art_id], max_input_bytes=1024 * 1024)
            assert len(a_files) == 1
            b_files = await bind_project_files(db, proj_b.id, actor.id, artifact_ids=[art_id], max_input_bytes=1024 * 1024)
            assert len(b_files) == 1
            s_files = await attach_space_files(db, space_s.id, [art_id], actor)
            assert len(s_files) == 1
            refreshed = await db.get(Artifact, art_id)
            assert refreshed is not None and refreshed.expires_at is None

        # 2) 从 Project A 移除 -> Project B + Space S 仍持有引用，保持永久保留
        async with sessions() as db:
            await remove_project_file(db, proj_a.id, a_files[0].id, actor.id, artifact_settings=settings)
            refreshed = await db.get(Artifact, art_id)
            assert refreshed is not None and refreshed.expires_at is None

        # 3) 删除 Project B -> Space S 仍持有引用，跨领域引用计数必须阻止恢复 expires_at
        async with sessions() as db:
            b_obj = await db.get(Project, proj_b.id)
            assert b_obj is not None
            await delete_project(db, proj_b.id, actor.id, expected_version=b_obj.version, artifact_settings=settings)
            refreshed = await db.get(Artifact, art_id)
            assert refreshed is not None and refreshed.expires_at is None

        # 运行 GC：产物与底层对象都必须完好保留
        deleted_db, deleted_blobs = await prune_artifacts(sessions, settings=settings)
        assert deleted_db == 0 and deleted_blobs == 0
        assert fake_s3.exists(settings.s3_bucket, s3_obj_key)

        # 4) 从 Space S 移除（最后一个持久引用释放）-> 恢复标准 expires_at
        async with sessions() as db:
            await delete_space_file(db, space_s.id, s_files[0].id, actor.id, artifact_settings=settings)
            refreshed = await db.get(Artifact, art_id)
            assert refreshed is not None and refreshed.expires_at is not None

        # 5) 模拟到期后运行 GC -> 产物软删除且底层对象被回收
        async with sessions() as db:
            await db.execute(
                update(Artifact)
                .where(Artifact.id == art_id)
                .values(expires_at=shanghai_now(naive=True) - timedelta(hours=1))
            )
            await db.commit()
        deleted_db, _deleted_orphans = await prune_artifacts(sessions, settings=settings)
        assert deleted_db == 1
        async with sessions() as db:
            refreshed = await db.get(Artifact, art_id)
            assert refreshed is not None and refreshed.is_deleted == 1
        assert not fake_s3.exists(settings.s3_bucket, s3_obj_key)

        # 6) 反向验证：Space 删除（delete_space）在存在 Project 引用时不释放，无 Project 引用时才释放
        async with sessions() as db:
            art2 = await _seed_ready_artifact(
                db,
                owner_id=actor.id,
                filename="space_delete_ref.md",
                content=b"space delete test",
                expires_at=shanghai_now(naive=True) + timedelta(days=2),
                settings=settings,
            )
            art3 = await _seed_ready_artifact(
                db,
                owner_id=actor.id,
                filename="space_only.md",
                content=b"space only",
                expires_at=shanghai_now(naive=True) + timedelta(days=2),
                settings=settings,
            )
            art2_id, art3_id = art2.id, art3.id
            await db.commit()
        async with sessions() as db:
            await bind_project_files(db, proj_a.id, actor.id, artifact_ids=[art2_id], max_input_bytes=1024 * 1024)
            await attach_space_files(db, space_s.id, [art2_id, art3_id], actor)
        async with sessions() as db:
            sp_obj = await db.get(CollabSpace, space_s.id)
            assert sp_obj is not None
            await delete_space(db, space_s.id, actor.id, expected_version=sp_obj.version, artifact_settings=settings)
            r2 = await db.get(Artifact, art2_id)
            r3 = await db.get(Artifact, art3_id)
            assert r2 is not None and r2.expires_at is None  # 仍被 Project A 引用
            assert r3 is not None and r3.expires_at is not None  # 仅 Space S 引用，解散后恢复过期时间
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_space_file_availability_consistent_across_list_stats_blackboard_and_mount(tmp_path: Path) -> None:
    """空间文件列表、版本链、任务统计、黑板可见集合与 /input 挂载对过期/缺失对象语义完全一致。"""
    register_space_plugins()
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'stage3d_space_avail.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        async with sessions() as db:
            actor = await _seed_user(db, 1, "bob")
            space = await _seed_space(db, actor.id, "Consistency Space")
            run = await create_run(db, actor.id, input_text="produce files", space_id=space.id)

            valid_art = await _seed_ready_artifact(
                db,
                owner_id=actor.id,
                filename="valid.md",
                content=b"valid content",
                run_id=run.id,
            )
            expired_art = await _seed_ready_artifact(
                db,
                owner_id=actor.id,
                filename="expired.md",
                content=b"expired content",
                run_id=run.id,
            )
            await archive_artifact_to_space(
                db,
                space_id=space.id,
                artifact_id=valid_art.id,
                filename=valid_art.filename,
                media_type=valid_art.media_type,
                byte_size=int(valid_art.byte_size),
                source_type=SpaceFileSource.AGENT_GENERATED,
                producer_user_id=actor.id,
                run_id=run.id,
            )
            expired_row = await archive_artifact_to_space(
                db,
                space_id=space.id,
                artifact_id=expired_art.id,
                filename=expired_art.filename,
                media_type=expired_art.media_type,
                byte_size=int(expired_art.byte_size),
                source_type=SpaceFileSource.AGENT_GENERATED,
                producer_user_id=actor.id,
                run_id=run.id,
            )
            # 模拟历史过期对象
            await db.execute(
                update(Artifact)
                .where(Artifact.id == expired_art.id)
                .values(expires_at=shanghai_now(naive=True) - timedelta(minutes=5))
            )
            await db.commit()

            # 1) 列表与版本链明确标注 available=False
            listed = await list_space_files(db, space.id, actor.id)
            by_name = {item.filename: item for item in listed}
            assert by_name["valid.md"].available is True
            assert by_name["expired.md"].available is False

            versions = await list_space_file_versions(db, space.id, expired_row.id, actor.id)
            assert len(versions) == 1 and versions[0].available is False

            # 2) 黑板与 /input 挂载一致排除过期对象
            visible = await list_run_visible_space_files(db, run)
            assert [item.artifact_id for item in visible] == [valid_art.id]

            scoped_ids = await list_run_scoped_space_artifact_ids(db, run)
            assert scoped_ids == [valid_art.id]

            # 3) 空间任务列表 artifact_count 统计排除过期对象
            runs_summary = await list_space_runs(db, space.id, actor.id)
            target_summary = next(item for item in runs_summary if item.run_id == run.id)
            assert target_summary.artifact_count == 1
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_concurrent_bind_and_run_completion_no_deadlock_or_duplicate_version() -> None:
    """PG 16 双会话并发交错验证：手动绑定 + 主运行完成 + 晚到子代理完成同项目同名文件，零死锁、零锁序反转、零重号版本。"""
    register_project_plugins()
    db_name = f"yp_stage3d_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG 16 双会话锁序验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'"))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG 16 双会话锁序验证: {exc}")

    test_engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        rounds = 6
        manual_art_ids: list[str] = []
        run_ids: list[str] = []
        late_child_ids: list[str] = []

        async with sessions.begin() as db:
            actor = await _seed_user(db, 1, "pg_owner")
            project = await _seed_project(db, actor.id, "PG Concurrent Project")
            project_id = project.id

            # 预先准备一个已终结父运行用于晚到子代理归档验证
            parent_run = await create_run(db, actor.id, input_text="parent", project_id=project_id)
            claimed_parent = await claim_run(db, parent_run.id, worker_id="w-parent")
            await complete_run(db, claimed_parent.id, attempt=attempt_from_run(claimed_parent))

            for idx in range(rounds):
                m_art = await _seed_ready_artifact(
                    db,
                    owner_id=actor.id,
                    filename="report.md",
                    content=f"manual-{idx}".encode(),
                    source=ArtifactOrigin.UPLOAD,
                    expires_at=shanghai_now(naive=True) + timedelta(days=7),
                )
                manual_art_ids.append(m_art.id)

                run = await create_run(db, actor.id, input_text=f"run-{idx}", project_id=project_id)
                claimed = await claim_run(db, run.id, worker_id=f"w-main-{idx}")
                await _seed_ready_artifact(
                    db,
                    owner_id=actor.id,
                    filename="report.md",
                    content=f"agent-{idx}".encode(),
                    run_id=claimed.id,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE,
                    expires_at=shanghai_now(naive=True) + timedelta(days=7),
                )
                run_ids.append(claimed.id)

                child = await create_run(
                    db,
                    actor.id,
                    input_text=f"late-child-{idx}",
                    project_id=project_id,
                    parent_run_id=parent_run.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                await _seed_ready_artifact(
                    db,
                    owner_id=actor.id,
                    filename="report.md",
                    content=f"late-child-{idx}".encode(),
                    run_id=child.id,
                    source=ArtifactOrigin.GENERATED,
                    visibility=ArtifactVisibility.DELIVERABLE,
                    expires_at=shanghai_now(naive=True) + timedelta(days=7),
                )
                late_child_ids.append(child.id)

        async def _manual_bind_worker() -> None:
            for art_id in manual_art_ids:
                async with sessions() as db:
                    await bind_project_files(
                        db,
                        project_id,
                        1,
                        artifact_ids=[art_id],
                        max_input_bytes=10 * 1024 * 1024,
                    )

        async def _run_complete_worker() -> None:
            for rid in run_ids:
                async with sessions.begin() as db:
                    run_obj = await db.get(AgentRun, rid)
                    assert run_obj is not None
                    await complete_run(db, rid, attempt=attempt_from_run(run_obj))

        async def _late_child_worker() -> None:
            for idx, cid in enumerate(late_child_ids):
                async with sessions.begin() as db:
                    claimed_child = await claim_run(db, cid, worker_id=f"w-child-{idx}")
                async with sessions.begin() as db:
                    child_obj = await db.get(AgentRun, claimed_child.id)
                    assert child_obj is not None
                    await complete_run(db, cid, attempt=attempt_from_run(child_obj))

        # 三路真实并发会话同时交错执行：手动 bind + 主运行 complete_run + 晚到子代理 complete_run
        await asyncio.gather(
            _manual_bind_worker(),
            _run_complete_worker(),
            _late_child_worker(),
        )

        # 校验严格不变量：零死锁、零重号版本号、唯一 is_latest、全部产物已锁定永久保留
        async with sessions() as db:
            rows = list(
                (
                    await db.scalars(
                        select(ProjectFile)
                        .where(
                            ProjectFile.project_id == project_id,
                            ProjectFile.filename == "report.md",
                            ProjectFile.removed_at.is_(None),
                            ProjectFile.is_deleted == 0,
                        )
                        .order_by(ProjectFile.version_no.asc())
                    )
                ).all()
            )
            expected_total = rounds * 3
            assert len(rows) == expected_total
            versions = [int(r.version_no) for r in rows]
            assert versions == list(range(1, expected_total + 1))
            latest_rows = [r for r in rows if r.is_latest]
            assert len(latest_rows) == 1
            assert int(latest_rows[0].version_no) == expected_total

            arts = list(
                (
                    await db.scalars(
                        select(Artifact).where(Artifact.id.in_([r.artifact_id for r in rows]))
                    )
                ).all()
            )
            assert len(arts) == expected_total
            assert all(art.expires_at is None for art in arts)

            # 再次幂等触发 hook 不得产生重复版本
            last_run = await db.get(AgentRun, run_ids[-1])
            assert last_run is not None
            await _project_run_completion_hook(db, last_run, shanghai_now(naive=True))
            await db.commit()
            rows_after = list(
                (
                    await db.scalars(
                        select(ProjectFile).where(
                            ProjectFile.project_id == project_id,
                            ProjectFile.filename == "report.md",
                            ProjectFile.removed_at.is_(None),
                            ProjectFile.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert len(rows_after) == expected_total
    finally:
        await test_engine.dispose()
        try:
            async with admin_engine.connect() as conn:
                await conn.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                    ),
                    {"db_name": db_name},
                )
                await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        finally:
            await admin_engine.dispose()
