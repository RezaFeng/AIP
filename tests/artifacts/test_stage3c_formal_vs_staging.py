# -*- coding: utf-8 -*-
"""Stage 3C 离线 S3 桩测试：可变 staging 与不可变 READY 正式对象分离、并发 complete、配额、GC、Range/ETag 与显式/自动发布重入。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import hashlib
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactState
from app.core.enums.run import RunState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEventSequence
from app.services.artifacts.blob import (
    DEFAULT_BLOB_NAMESPACE,
    STAGING_BLOB_NAMESPACE,
    BlobIntegrityError,
    open_blob_stream,
    write_bytes_blob,
)
from app.services.artifacts.codecs import ArtifactQuotaExceededError
from app.services.artifacts.derived import get_or_extract_document
from app.services.artifacts.store import (
    _complete_artifact_upload_core,
    _init_artifact_upload_core,
    open_artifact_download,
    prune_artifacts,
    stage_generated_artifact,
)
from app.services.runtime.lifecycle import (
    AttemptRef,
    acknowledge_cancel,
    request_cancel,
)
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.tools.builtin.workspace import publish_workspace_output_deliverables
from tests.support.artifacts import parse_presigned_s3_url, put_presigned_upload
from tests.support.s3 import InMemoryS3Client
from tests.support.v2 import create_test_sqlite_engine


async def _setup_db(tmp_path: Path, name: str = "stage3c.db"):
    engine = create_test_sqlite_engine(tmp_path / name)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="u1", password="x", role="admin"))
        db.add(Admin(id=2, username="u2", password="x", role="admin"))
    return engine, sessions


@pytest.mark.anyio
async def test_staging_mutation_never_affects_immutable_ready_object_download_range_etag_and_derived(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """预签名 PUT 仅指向 staging；complete 从已校验字节提交不可变正式对象；事后篡改 staging 绝不影响 READY、Range、ETag 与派生切片。"""
    engine, sessions = await _setup_db(tmp_path, "staging-immutable.db")
    settings = ArtifactStorageSettings(s3_bucket="test-3c", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=settings.s3_bucket)

    payload_v1 = b"Hello immutable formal artifact payload v1!"
    async with sessions() as db:
        init = await _init_artifact_upload_core(
            db,
            1,
            filename="report.txt",
            byte_size=len(payload_v1),
            settings=settings,
        )
    artifact_id = init["artifact_id"]
    bucket, staging_obj_key = parse_presigned_s3_url(init["upload_url"])
    assert bucket == settings.s3_bucket
    assert staging_obj_key.startswith(f"{settings.s3_prefix}staging/")

    # 1. 客户端 PUT 到 staging 键并 complete
    put_presigned_upload(init["upload_url"], payload_v1, s3_client=fake_s3, content_type="text/plain")
    async with sessions() as db:
        ready = await _complete_artifact_upload_core(db, artifact_id, 1, settings=settings)

    assert ready["sha256"] == hashlib.sha256(payload_v1).hexdigest()
    assert ready["byte_size"] == len(payload_v1)

    async with sessions() as db:
        row = await db.get(Artifact, artifact_id)
        assert row is not None
        assert row.state == ArtifactState.READY
        formal_key = row.storage_key
    assert f"{settings.s3_prefix}staging/{formal_key}" != staging_obj_key
    assert fake_s3.exists(settings.s3_bucket, f"{settings.s3_prefix}{formal_key}")
    assert not fake_s3.exists(settings.s3_bucket, staging_obj_key)

    # 2. 客户端复用旧预签名 PUT URL 覆写 staging 键为恶意字节 -> READY 正式对象、Range、ETag 与派生切片纹丝不动
    put_presigned_upload(init["upload_url"], b"TAMPERED-STAGING-CONTENT-XXXX", s3_client=fake_s3)
    async with sessions() as db:
        dl = await open_artifact_download(db, artifact_id, 1, byte_range=(6, 14), settings=settings)
        assert dl.etag == f'"{hashlib.sha256(payload_v1).hexdigest()}"'
        assert dl.stream is not None
        chunks = [c async for c in dl.stream.chunks]
        assert b"".join(chunks) == b"immutable"

        extracted = await get_or_extract_document(
            formal_key,
            expected_sha256=hashlib.sha256(payload_v1).hexdigest(),
            expected_size=len(payload_v1),
            media_type="text/plain",
            max_bytes=1024 * 1024,
            settings=settings,
        )
        assert extracted.text.startswith("Hello immutable")

    # 3. 正式对象若在 verify 与 Range 读取之间被底层异常篡改（ETag 变化），open_blob_stream 必须抛出 BlobIntegrityError
    orig_get = fake_s3.get_object
    call_count = {"n": 0}

    def _mutate_on_range_get(**kwargs: Any) -> dict[str, Any]:
        call_count["n"] += 1
        if "Range" in kwargs:
            fake_s3.overwrite_bytes(settings.s3_bucket, f"{settings.s3_prefix}{formal_key}", b"Z" * len(payload_v1))
        return orig_get(**kwargs)

    fake_s3.get_object = _mutate_on_range_get  # type: ignore[method-assign]
    with pytest.raises(BlobIntegrityError):
        await open_blob_stream(
            formal_key,
            byte_range=(0, 5),
            expected_sha256=hashlib.sha256(payload_v1).hexdigest(),
            expected_size=len(payload_v1),
            settings=settings,
        )
    await engine.dispose()


@pytest.mark.anyio
async def test_concurrent_complete_charges_quota_once_and_loser_never_deletes_winner_object(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """两个并发 complete 同时完成正式对象准备后竞态提交：配额最多扣一次，失败者复用胜者结果并仅删己方未提交对象。"""
    engine, sessions = await _setup_db(tmp_path, "concurrent-complete.db")
    payload = b"concurrent upload payload 1234567890"
    settings = ArtifactStorageSettings(
        s3_bucket="test-3c-race",
        s3_prefix="y-point/artifacts/",
        owner_max_files=1,
        owner_max_bytes=len(payload),
    )
    fake_s3.create_bucket(Bucket=settings.s3_bucket)

    async with sessions() as db:
        init = await _init_artifact_upload_core(db, 1, filename="race.txt", byte_size=len(payload), settings=settings)
    artifact_id = init["artifact_id"]
    put_presigned_upload(init["upload_url"], payload, s3_client=fake_s3)

    # 屏障：确保两个协程都在事务外上传完各自的 formal_key 后再同时进入短提交事务
    import app.services.artifacts.store as store_mod

    orig_commit_temp = store_mod.commit_temp_blob
    uploaded_formal_keys: list[str] = []
    both_uploaded = asyncio.Event()

    async def _barrier_commit_temp(temp_path: Path, key: str, **kwargs: Any) -> None:
        await orig_commit_temp(temp_path, key, **kwargs)
        uploaded_formal_keys.append(key)
        if len(uploaded_formal_keys) >= 2:
            both_uploaded.set()
        await asyncio.wait_for(both_uploaded.wait(), timeout=5.0)

    monkeypatch.setattr(store_mod, "commit_temp_blob", _barrier_commit_temp)

    async def _run_complete() -> dict[str, Any]:
        async with sessions() as db:
            return await _complete_artifact_upload_core(db, artifact_id, 1, settings=settings)

    res1, res2 = await asyncio.gather(_run_complete(), _run_complete())
    assert res1["id"] == artifact_id
    assert res2["id"] == artifact_id
    assert res1["sha256"] == res2["sha256"] == hashlib.sha256(payload).hexdigest()
    assert len(uploaded_formal_keys) == 2

    async with sessions() as db:
        row = await db.get(Artifact, artifact_id)
        assert row is not None and row.state == ArtifactState.READY
        winner_key = row.storage_key

    loser_key = next(k for k in uploaded_formal_keys if k != winner_key)
    assert fake_s3.exists(settings.s3_bucket, f"{settings.s3_prefix}{winner_key}")
    assert not fake_s3.exists(settings.s3_bucket, f"{settings.s3_prefix}{loser_key}")
    await engine.dispose()


@pytest.mark.anyio
async def test_quota_exceeded_abort_and_reentrant_gc_cleans_staging_and_uncommitted_formal(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """配额不足拒绝并清理暂存+未提交正式对象；可重入 GC 回收过期暂存、提交前退出遗留正式对象及提交后残留暂存，同时保护在途上传。"""
    engine, sessions = await _setup_db(tmp_path, "quota-and-gc.db")
    settings = ArtifactStorageSettings(
        s3_bucket="test-3c-gc",
        s3_prefix="y-point/artifacts/",
        owner_max_files=10,
        owner_max_bytes=20,
    )
    fake_s3.create_bucket(Bucket=settings.s3_bucket)

    # 1. 声明 10 B，实际 PUT 30 B -> complete 复核配额差额失败，清理暂存与未提交正式对象
    async with sessions() as db:
        init_over = await _init_artifact_upload_core(db, 1, filename="over.txt", byte_size=10, settings=settings)
    over_id = init_over["artifact_id"]
    _, over_staging_obj = parse_presigned_s3_url(init_over["upload_url"])
    put_presigned_upload(init_over["upload_url"], b"x" * 30, s3_client=fake_s3)

    async with sessions() as db:
        with pytest.raises(ArtifactQuotaExceededError):
            await _complete_artifact_upload_core(db, over_id, 1, settings=settings)

    assert not fake_s3.exists(settings.s3_bucket, over_staging_obj)
    # artifacts/ 下不应残留未提交正式对象
    remaining_formal = [
        item["Key"]
        for item in fake_s3.list_objects_v2(Bucket=settings.s3_bucket, Prefix=settings.s3_prefix).get("Contents", [])
    ]
    assert remaining_formal == []

    # 2. 可重入 GC 验证 4 类对象
    old_dt = shanghai_now() - timedelta(hours=3)
    # 2a. 过期 PENDING 暂存上传
    async with sessions() as db:
        init_exp = await _init_artifact_upload_core(db, 1, filename="exp.txt", byte_size=5, settings=settings)
    _, exp_staging_obj = parse_presigned_s3_url(init_exp["upload_url"])
    put_presigned_upload(init_exp["upload_url"], b"hello", s3_client=fake_s3)
    async with sessions.begin() as db:
        exp_row = await db.get(Artifact, init_exp["artifact_id"])
        assert exp_row is not None
        exp_row.expires_at = shanghai_now(naive=True) - timedelta(minutes=5)

    # 2b. 在途未过期 PENDING 暂存上传（必须保留！）
    async with sessions() as db:
        init_live = await _init_artifact_upload_core(db, 1, filename="live.txt", byte_size=5, settings=settings)
    _, live_staging_obj = parse_presigned_s3_url(init_live["upload_url"])
    put_presigned_upload(init_live["upload_url"], b"alive", s3_client=fake_s3)
    fake_s3.set_last_modified(settings.s3_bucket, live_staging_obj, old_dt)

    # 2c. 提交前崩溃遗留的未提交正式对象（位于 artifacts/）
    orphan_formal_key = "1" * 32
    await write_bytes_blob(orphan_formal_key, b"uncommitted-formal", namespace=DEFAULT_BLOB_NAMESPACE, settings=settings)
    fake_s3.set_last_modified(settings.s3_bucket, f"{settings.s3_prefix}{orphan_formal_key}", old_dt)

    # 2d. 提交后崩溃残留的 staging 对象（DB 已无对应 PENDING 行）
    leftover_staging_key = "2" * 32
    await write_bytes_blob(leftover_staging_key, b"leftover-staging", namespace=STAGING_BLOB_NAMESPACE, settings=settings)
    fake_s3.set_last_modified(settings.s3_bucket, f"{settings.s3_prefix}staging/{leftover_staging_key}", old_dt)

    expired_count, orphaned_count = await prune_artifacts(sessions, settings=settings)
    assert expired_count == 1
    assert orphaned_count == 2
    assert not fake_s3.exists(settings.s3_bucket, exp_staging_obj)
    assert not fake_s3.exists(settings.s3_bucket, f"{settings.s3_prefix}{orphan_formal_key}")
    assert not fake_s3.exists(settings.s3_bucket, f"{settings.s3_prefix}staging/{leftover_staging_key}")
    assert fake_s3.exists(settings.s3_bucket, live_staging_obj)

    # 再次重入 prune_artifacts 幂等为 (0, 0)
    assert await prune_artifacts(sessions, settings=settings) == (0, 0)
    await engine.dispose()


@pytest.mark.anyio
async def test_explicit_and_auto_publish_idempotency_intentional_republish_and_cancel_preservation(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """显式发布按 action_id 幂等重入且支持新 action_id 有意重发；取消后保留显式 READY 文件；自动发布按 checkpoint 幂等且不重复发同摘要文件。"""
    engine, sessions = await _setup_db(tmp_path, "publish-reentry.db")
    art_settings = ArtifactStorageSettings(s3_bucket="test-3c-pub", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    ws_root = tmp_path / "ws"
    ws_root.mkdir()
    settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap"),
            workspace_dir=str(ws_root),
            enable_network_deny_policy=False,
        ),
    )

    run1 = AgentRun(
        id="run-pub-1",
        tenant_id=1,
        owner_id=1,
        session_id="sess-pub-1",
        thread_id="th-pub-1",
        state=RunState.RUNNING,
        lease_epoch=1,
        lease_token="1:tok-pub-1",
        worker_id="w-1",
    )
    run2 = AgentRun(
        id="run-pub-2",
        tenant_id=1,
        owner_id=2,
        session_id="sess-pub-2",
        thread_id="th-pub-2",
        state=RunState.RUNNING,
        lease_epoch=1,
        lease_token="1:tok-pub-2",
        worker_id="w-1",
    )
    async with sessions.begin() as db:
        db.add_all(
            [
                run1,
                run2,
                AgentRunEventSequence(run_id=run1.id),
                AgentRunEventSequence(run_id=run2.id),
            ]
        )

    # 1. 显式发布：同一 action_id 重入幂等返回同一 artifact；不同 action_id 有意再次发布新版本不冲突
    exp1 = await stage_generated_artifact(
        sessions,
        run1.id,
        1,
        "1:tok-pub-1",
        "summary.md",
        b"# v1 summary",
        publish_ready=True,
        source_path="output/summary.md",
        action_id="act-001",
        expected_lease_epoch=1,
        settings=art_settings,
    )
    exp1_retry = await stage_generated_artifact(
        sessions,
        run1.id,
        1,
        "1:tok-pub-1",
        "summary.md",
        b"# v1 summary",
        publish_ready=True,
        source_path="output/summary.md",
        action_id="act-001",
        expected_lease_epoch=1,
        settings=art_settings,
    )
    assert exp1_retry.id == exp1.id

    exp2 = await stage_generated_artifact(
        sessions,
        run1.id,
        1,
        "1:tok-pub-1",
        "summary.md",
        b"# v2 revised summary",
        publish_ready=True,
        source_path="output/summary.md",
        action_id="act-002",
        expected_lease_epoch=1,
        settings=art_settings,
    )
    assert exp2.id != exp1.id

    # 2. 不同所有者相同内容摘要绝不合并所有权
    other_owner_art = await stage_generated_artifact(
        sessions,
        run2.id,
        2,
        "1:tok-pub-2",
        "summary.md",
        b"# v1 summary",
        publish_ready=True,
        source_path="output/summary.md",
        action_id="act-001",
        expected_lease_epoch=1,
        settings=art_settings,
    )
    assert other_owner_art.id != exp1.id
    assert other_owner_art.owner_id == 2

    # 3. 自动发布：与本轮已显式发布内容一致的 output/summary.md 自动跳过不重复发；新增 output/extra.md 按 checkpoint 幂等重入
    bwrap = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    bwrap._bwrap_mode = "none"
    mgr = SandboxSessionManager(backend=bwrap, settings=settings, owns_backend=False)
    ws_be = SandboxWorkspaceBackend(manager=mgr, sessions=sessions, run=run1, settings=settings)
    ws = wrap_run_workspace(ws_be, readonly=False)
    cap = SandboxWorkspaceCapability(ws, backend=ws_be)
    await ws.write_bytes("/workspace/output/summary.md", b"# v2 revised summary")
    await ws.write_bytes("/workspace/output/extra.md", b"extra auto deliverable")

    auto_first = await publish_workspace_output_deliverables(
        sessions,
        run1,
        "1:tok-pub-1",
        cap,
        settings=settings,
        publish_ready=False,
        replace_pending=True,
        checkpoint_id="ckpt-final-1",
    )
    by_name = {item["filename"]: item["artifact_id"] for item in auto_first}
    assert set(by_name) == {"summary.md", "extra.md"}
    # summary.md 直接幂等复用已显式发布的 exp2，不产生重复行
    assert by_name["summary.md"] == exp2.id
    extra_id = by_name["extra.md"]
    auto_retry = await publish_workspace_output_deliverables(
        sessions,
        run1,
        "1:tok-pub-1",
        cap,
        settings=settings,
        publish_ready=False,
        replace_pending=True,
        checkpoint_id="ckpt-final-1",
    )
    assert [item["artifact_id"] for item in auto_retry] == [item["artifact_id"] for item in auto_first]

    # 4. 随后取消 Run：显式已发布的 READY 交付物按既有契约保留，而未晋升的 PENDING 自动暂存仍保持 PENDING
    async with sessions.begin() as db:
        await request_cancel(db, run1.id, 1)
        attempt = AttemptRef(tenant_id=1, run_id=run1.id, worker_id="w-1", epoch=1, token="1:tok-pub-1")
        cancelled = await acknowledge_cancel(db, run1.id, attempt)
        assert cancelled is not None and cancelled.state == RunState.CANCELLED

    async with sessions() as db:
        rows = list((await db.scalars(select(Artifact).where(Artifact.run_id == run1.id))).all())
        by_id = {r.id: r for r in rows}
        assert len(rows) == 3  # exp1, exp2, extra（无重复 summary）
        assert by_id[exp1.id].state == ArtifactState.READY
        assert by_id[exp2.id].state == ArtifactState.READY
        assert by_id[extra_id].state == ArtifactState.PENDING
    await engine.dispose()


@pytest.mark.anyio
async def test_post_commit_error_never_deletes_committed_ready_formal_blob(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """上传 complete 与产物发布在 DB 事务提交成功后，若后续读取或事件通知抛错，绝不得误删已提交的 READY 正式对象。"""
    engine, sessions = await _setup_db(tmp_path, "post-commit-safe.db")
    settings = ArtifactStorageSettings(s3_bucket="test-3c-post", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=settings.s3_bucket)

    # 1. _complete_artifact_upload_core 提交后 scalar 重载抛错 -> 已提交 formal 对象必须完好保留
    payload = b"committed upload payload"
    async with sessions() as db:
        init = await _init_artifact_upload_core(db, 1, filename="safe.txt", byte_size=len(payload), settings=settings)
    artifact_id = init["artifact_id"]
    put_presigned_upload(init["upload_url"], payload, s3_client=fake_s3, content_type="text/plain")

    async with sessions() as db:
        orig_scalar = db.scalar
        commit_done = {"flag": False}
        orig_commit = db.commit

        async def _commit_wrapper() -> None:
            await orig_commit()
            commit_done["flag"] = True

        async def _failing_post_commit_scalar(*args: Any, **kwargs: Any) -> Any:
            if commit_done["flag"]:
                raise RuntimeError("simulated post-commit reload failure")
            return await orig_scalar(*args, **kwargs)

        monkeypatch.setattr(db, "commit", _commit_wrapper)
        monkeypatch.setattr(db, "scalar", _failing_post_commit_scalar)
        with pytest.raises(RuntimeError, match="simulated post-commit reload failure"):
            await _complete_artifact_upload_core(db, artifact_id, 1, settings=settings)

    async with sessions() as db:
        row = await db.get(Artifact, artifact_id)
        assert row is not None and row.state == ArtifactState.READY
        formal_obj_key = f"{settings.s3_prefix}{row.storage_key}"
    assert fake_s3.exists(settings.s3_bucket, formal_obj_key)

    # 2. stage_generated_artifact 提交后 notify_run_event 抛错 -> 已提交 formal 对象必须完好保留
    run = AgentRun(
        id="run-post-commit",
        owner_id=1,
        thread_id="t-post",
        state=RunState.RUNNING,
        lease_token="1:tok-post",
        lease_epoch=1,
        version=1,
        status=1,
        is_deleted=0,
    )
    async with sessions.begin() as db:
        db.add(run)
        db.add(AgentRunEventSequence(run_id=run.id))

    async def _boom_notify(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("simulated redis notify failure")

    from app.core.execution import get_run_event_sink

    monkeypatch.setattr(get_run_event_sink(), "notify_run_event", _boom_notify)
    with pytest.raises(RuntimeError, match="simulated redis notify failure"):
        await stage_generated_artifact(
            sessions,
            run.id,
            1,
            "1:tok-post",
            "deliverable.md",
            b"# committed deliverable",
            publish_ready=True,
            action_id="act-post-1",
            expected_lease_epoch=1,
            settings=settings,
        )

    async with sessions() as db:
        gen_row = await db.scalar(select(Artifact).where(Artifact.run_id == run.id))
        assert gen_row is not None and gen_row.state == ArtifactState.READY
        gen_obj_key = f"{settings.s3_prefix}{gen_row.storage_key}"
    assert fake_s3.exists(settings.s3_bucket, gen_obj_key)
    await engine.dispose()
