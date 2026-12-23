# -*- coding: utf-8 -*-
"""验证纯 S3 兼容对象存储生命周期、客户端池化、分页 GC、在用保护、命名空间 GC、配额咨询锁与桶自动创建。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

from botocore.exceptions import ClientError
from fastapi import Request, UploadFile
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.v2 import artifacts as artifact_api
from app.core.config import get_config
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.sandbox import SandboxLease
import app.services.artifacts.blob as private_blob_store
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    clear_s3_client_cache,
    write_bytes_blob,
)
import app.services.artifacts.codecs as artifact_codecs
from app.services.artifacts.context import save_run_attachments
from app.services.artifacts.derived import clear_derived_l1_cache
from app.services.artifacts.store import (
    ArtifactConflictError,
    ArtifactQuotaExceededError,
    _lock_owner_quota,
    delete_user_artifact,
    enforce_owner_quota,
    precheck_owner_quota,
    prune_artifacts,
    stage_generated_artifact,
)
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run, attempt_from_run
from tests.support.artifacts import save_test_upload as save_upload, seed_ready_generated_artifact as publish_generated_artifact
from tests.support.s3 import ORIGINAL_GET_S3_CLIENT, InMemoryS3Client
from tests.support.v2 import create_test_sqlite_engine


def _s3_settings(**overrides: Any) -> ArtifactStorageSettings:
    params: dict[str, Any] = {
        "s3_bucket": "private-test",
        "s3_endpoint_url": "http://127.0.0.1:9000",
        "s3_region": "us-east-1",
        "s3_access_key_id": "test",
        "s3_secret_access_key": "secret",
        "s3_prefix": "y-point/artifacts/",
    }
    params.update(overrides)
    return ArtifactStorageSettings(**params)


def _patch_s3_config(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_S3_BUCKET", "private-test")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_ENDPOINT_URL", "http://127.0.0.1:9000")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_REGION", "us-east-1")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_ACCESS_KEY_ID", "test")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_PREFIX", "y-point/artifacts/")


@pytest.mark.anyio
async def test_s3_artifact_lifecycle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_s3: InMemoryS3Client) -> None:
    """对象上传、受控下载、产物发布和失联对象清理共用随机键，无本地落盘残留。"""
    s3_settings = _s3_settings()
    _patch_s3_config(monkeypatch)
    private_blob_store.ensure_s3_bucket(s3_settings)
    engine = create_test_sqlite_engine(tmp_path / "s3-artifacts.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s3-owner", password="not-used", role="user", status=1, is_deleted=0))
            uploaded = await save_upload(UploadFile(file=io.BytesIO(b"private input"), filename="input.txt"), 1, settings=s3_settings)
            assert fake_s3.get_bytes("private-test", f"y-point/artifacts/{uploaded.storage_key}") == b"private input"
            db.add(uploaded)
            run = await create_run(db, 1, input_text="生成产物")
            claimed = await claim_run(db, run.id)
            await complete_run(db, run.id, attempt_from_run(claimed), final_text="完成")
        async with sessions() as db:
            response = await artifact_api.download_artifact_route(
                uploaded.id,
                request=cast(Request, SimpleNamespace(headers={})),
                disposition="attachment",
                actor=cast(Admin, SimpleNamespace(id=1)),
                db=db,
            )
            body = b"".join([chunk async for chunk in response.body_iterator])
            assert body == b"private input"
            assert response.headers["x-content-type-options"] == "nosniff"
            assert response.headers["etag"] == f'"{uploaded.sha256}"'
        generated = await publish_generated_artifact(sessions, run.id, "export", "export.txt", b"export", settings=s3_settings)
        assert fake_s3.get_bytes("private-test", f"y-point/artifacts/{generated.storage_key}") == b"export"
        assert await private_blob_store.read_blob(generated.storage_key, max_bytes=6, settings=s3_settings) == b"export"
        with pytest.raises(ValueError, match="读取限制"):
            await private_blob_store.read_blob(generated.storage_key, max_bytes=3, settings=s3_settings)
        assert fake_s3.encryption == []

        invalid_retention = _s3_settings(retention_days=0)
        before = fake_s3.objects("private-test")
        with pytest.raises(artifact_codecs.ArtifactValidationError, match="保留天数"):
            await save_upload(UploadFile(file=io.BytesIO(b"invalid retention"), filename="bad.txt"), 1, settings=invalid_retention)
        assert fake_s3.objects("private-test") == before

        old_time = datetime.now(timezone.utc) - timedelta(hours=2)
        fake_s3.seed_object("private-test", f"y-point/artifacts/{'a' * 32}", b"orphan", last_modified=old_time)
        fake_s3.seed_object("private-test", "other-service/" + "b" * 32, b"keep", last_modified=old_time)
        expired, orphaned = await prune_artifacts(sessions, settings=s3_settings)
        assert expired == 0 and orphaned == 1
        assert not fake_s3.exists("private-test", f"y-point/artifacts/{'a' * 32}")
        assert fake_s3.exists("private-test", "other-service/" + "b" * 32)

        async with sessions() as db:
            await artifact_api.delete_artifact_route(uploaded.id, actor=cast(Admin, SimpleNamespace(id=1)), db=db)
        assert not fake_s3.exists("private-test", f"y-point/artifacts/{uploaded.storage_key}")

        with monkeypatch.context() as patcher:

            def fail_delete(**_kwargs):
                raise ClientError(
                    {"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}},
                    "DeleteObject",
                )

            patcher.setattr(fake_s3, "delete_object", fail_delete)
            async with sessions() as db:
                await artifact_api.delete_artifact_route(generated.id, actor=cast(Admin, SimpleNamespace(id=1)), db=db)
                deleted_artifact = await db.get(Artifact, generated.id)
                assert deleted_artifact is not None
                assert deleted_artifact.state == "deleted"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_s3_orphan_scan_paginates(tmp_path: Path, fake_s3: InMemoryS3Client) -> None:
    """前一页只有被引用对象时仍继续寻找后续页的孤儿对象。"""
    s3_settings = _s3_settings()
    private_blob_store.ensure_s3_bucket(s3_settings)
    engine = create_test_sqlite_engine(tmp_path / "paginated.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            for index, key in enumerate(("0" * 32, "a" * 32), start=1):
                db.add(
                    Artifact(
                        id=f"00000000-0000-4000-8000-{index:012d}",
                        owner_id=1,
                        filename="keep.txt",
                        media_type="text/plain",
                        byte_size=1,
                        sha256="0" * 64,
                        storage_key=key,
                        source="upload",
                        state="ready",
                        status=1,
                        is_deleted=0,
                    ),
                )
        old_time = datetime.now(timezone.utc) - timedelta(hours=2)
        fake_s3.seed_object("private-test", f"y-point/artifacts/{'0' * 32}", b"first", last_modified=old_time)
        fake_s3.seed_object("private-test", f"y-point/artifacts/{'a' * 32}", b"second", last_modified=old_time)
        fake_s3.seed_object("private-test", f"y-point/artifacts/{'b' * 32}", b"third", last_modified=old_time)
        fake_s3.seed_object("private-test", f"y-point/artifacts/{'c' * 32}", b"fourth", last_modified=old_time)
        fake_s3.seed_object("private-test", "other-service/" + "c" * 32, b"untouched", last_modified=old_time)

        expired, orphaned = await prune_artifacts(sessions, limit=2, settings=s3_settings)
        assert (expired, orphaned) == (0, 2)
        assert len(fake_s3.list_calls) == 2
        assert fake_s3.list_calls[1]["ContinuationToken"] == f"y-point/artifacts/{'a' * 32}"
        remaining = fake_s3.objects("private-test")
        assert {key[-32:] for key in remaining if key.startswith("y-point/artifacts/")} == {"0" * 32, "a" * 32}
        assert "other-service/" + "c" * 32 in remaining
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_s3_client_pooling_reuses_single_boto3_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 S3 客户端进程级池化复用：多次读写仅构造 1 次 boto3 client。"""
    clear_s3_client_cache()
    fake = InMemoryS3Client(initial_buckets=("private-test",))
    client_creations = 0

    def make_client(*args, **kwargs):
        nonlocal client_creations
        client_creations += 1
        return fake

    monkeypatch.setattr(private_blob_store, "_get_s3_client", ORIGINAL_GET_S3_CLIENT)
    monkeypatch.setattr(private_blob_store.boto3, "client", make_client)
    settings = _s3_settings()
    try:
        key = uuid4().hex
        await write_bytes_blob(key, b"pooled-payload", settings=settings)
        assert await private_blob_store.read_blob(key, max_bytes=1024, settings=settings) == b"pooled-payload"
        await private_blob_store.delete_blob(key, settings=settings)
        assert client_creations == 1
    finally:
        clear_s3_client_cache()


@pytest.mark.anyio
async def test_gc_protects_active_pending_and_sandbox_namespace_and_active_delete_guard(
    tmp_path: Path,
    fake_s3: InMemoryS3Client,
) -> None:
    """验证活跃 RUNNING 任务的 PENDING 产物超 1h 不被 GC 误删、sandbox_snapshots 独立 GC 与生产删除在用保护。"""
    settings = ArtifactStorageSettings()
    engine = create_test_sqlite_engine(tmp_path / "gc.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="owner", password="x", role=UserRole.USER, status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="long running")
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            up_art = await save_upload(b"in-use upload", 1, filename="inuse.txt", settings=settings)
            db.add(up_art)
            await db.flush()
            await save_run_attachments(db, run.id, [up_art], {up_art.id})

        # 1. 生产删除接口拦截正在 RUNNING 使用的上传附件
        async with sessions() as db:
            with pytest.raises(ArtifactConflictError, match="未结束运行"):
                await delete_user_artifact(db, up_art.id, 1, settings=settings)

        # 2. 暂存 PENDING 产物，并将 expires_at 与 S3 LastModified 均拨到 2 小时前（模拟长审批中断）
        staged = await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "draft.txt", b"important draft", settings=settings)
        old_dt = datetime.now(timezone.utc) - timedelta(hours=2)
        fake_s3.set_last_modified(settings.s3_bucket, f"{settings.s3_prefix}{staged.storage_key}", old_dt)
        async with sessions.begin() as db:
            row = await db.get(Artifact, staged.id)
            assert row is not None
            row.expires_at = shanghai_now(naive=True) - timedelta(hours=2)

        # 3. 写入两条 sandbox_snapshots 命名空间对象：一条被 SandboxLease 引用，一条是孤儿
        live_snap = uuid4().hex
        orphan_snap = uuid4().hex
        await write_bytes_blob(live_snap, b"tar-live", namespace=SANDBOX_BLOB_NAMESPACE, settings=settings)
        await write_bytes_blob(orphan_snap, b"tar-orphan", namespace=SANDBOX_BLOB_NAMESPACE, settings=settings)
        snap_prefix = f"{settings.s3_prefix}{SANDBOX_BLOB_NAMESPACE}/"
        fake_s3.set_last_modified(settings.s3_bucket, f"{snap_prefix}{live_snap}", old_dt)
        fake_s3.set_last_modified(settings.s3_bucket, f"{snap_prefix}{orphan_snap}", old_dt)
        async with sessions.begin() as db:
            db.add(
                SandboxLease(
                    scope_key="u1:session:s1",
                    owner_id=1,
                    session_id="s1",
                    provider="local_bwrap",
                    state="hibernated",
                    snapshot_storage_key=live_snap,
                )
            )

        expired_n, orphan_n = await prune_artifacts(sessions, settings=settings)
        assert expired_n == 0 and orphan_n == 1
        assert fake_s3.exists(settings.s3_bucket, f"{settings.s3_prefix}{staged.storage_key}")
        assert fake_s3.exists(settings.s3_bucket, f"{snap_prefix}{live_snap}")
        assert not fake_s3.exists(settings.s3_bucket, f"{snap_prefix}{orphan_snap}")
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_quota_precheck_advisory_lock_and_enforcement(tmp_path: Path) -> None:
    """验证通过 PG 事务级咨询锁（SQLite 无锁串行）与预检强制执行配额。"""
    clear_s3_client_cache()
    clear_derived_l1_cache()
    engine = create_test_sqlite_engine(tmp_path / "quota.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="quota-user", password="x", role=UserRole.USER, status=1, is_deleted=0))
            run = await create_run(db, 1, input_text="quota-check")
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None

        call_order: list[str] = []
        executed_sql: list[tuple[str, dict]] = []

        class _PgDialect:
            name = "postgresql"

        class _PgBind:
            dialect = _PgDialect()

        class _FakePgSession:
            def get_bind(self):
                return _PgBind()

            async def scalar(self, _stmt):
                return 42

            async def execute(self, stmt, params=None):
                sql = str(stmt)
                if "pg_advisory_xact_lock" in sql:
                    call_order.append("advisory_lock")
                    executed_sql.append((sql, dict(params or {})))
                    return None
                call_order.append("usage_query")

                class _Res:
                    def one(self):
                        return (1, 100)

                return _Res()

        await _lock_owner_quota(cast(AsyncSession, _FakePgSession()), 42)
        assert len(executed_sql) == 1
        assert "pg_advisory_xact_lock" in executed_sql[0][0]
        assert "artifact_quota:" in executed_sql[0][0]
        assert executed_sql[0][1] == {"owner_id": "42"}

        call_order.clear()
        await enforce_owner_quota(
            cast(AsyncSession, _FakePgSession()),
            42,
            add_count=1,
            add_bytes=10,
            settings=ArtifactStorageSettings(owner_max_files=2, owner_max_bytes=1024),
        )
        assert call_order == ["advisory_lock", "usage_query"]

        s3_settings = ArtifactStorageSettings(
            owner_max_files=2,
            owner_max_bytes=10 * 1024 * 1024,
        )
        big_json = json.dumps({"items": [f"row-{i:04d}" for i in range(400)]}).encode("utf-8")
        await stage_generated_artifact(
            sessions,
            run.id,
            1,
            claimed.lease_token,
            "report.json",
            big_json,
            settings=s3_settings,
        )
        async with sessions() as db:
            with pytest.raises(ArtifactQuotaExceededError):
                await precheck_owner_quota(db, 1, add_count=2, add_bytes=0, settings=s3_settings)
            with pytest.raises(ArtifactQuotaExceededError):
                await enforce_owner_quota(db, 1, add_count=2, add_bytes=0, settings=s3_settings)

        second = await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "extra-a.txt", b"aaa", settings=s3_settings)
        with pytest.raises(ArtifactQuotaExceededError):
            await stage_generated_artifact(sessions, run.id, 1, claimed.lease_token, "extra-b.txt", b"bbb", settings=s3_settings)
        async with sessions.begin() as db:
            extra_row = await db.get(Artifact, second.id)
            assert extra_row is not None
            extra_row.state = ArtifactState.DELETED
    finally:
        clear_s3_client_cache()
        await engine.dispose()


def test_ensure_s3_bucket_creates_missing_handles_region_and_is_idempotent(
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: InMemoryS3Client,
) -> None:
    """验证 ensure_s3_bucket 自动建桶、幂等复用、并发已存在容错以及非 404 错误透传。"""
    assert "fresh-rustfs-bucket" not in fake_s3.buckets
    settings = _s3_settings(s3_bucket="fresh-rustfs-bucket", s3_region="us-east-1")
    private_blob_store.ensure_s3_bucket(settings)
    assert "fresh-rustfs-bucket" in fake_s3.buckets
    assert fake_s3.create_bucket_calls == ["fresh-rustfs-bucket"]

    private_blob_store.ensure_s3_bucket(settings)
    assert fake_s3.create_bucket_calls == ["fresh-rustfs-bucket"]

    captured_kwargs: list[dict] = []
    orig_create = fake_s3.create_bucket

    def spy_create(**kwargs):
        captured_kwargs.append(dict(kwargs))
        return orig_create(**kwargs)

    monkeypatch.setattr(fake_s3, "create_bucket", spy_create)
    cn_settings = _s3_settings(s3_bucket="cn-bucket", s3_region="cn-north-4")
    private_blob_store.ensure_s3_bucket(cn_settings)
    assert captured_kwargs == [{"Bucket": "cn-bucket", "CreateBucketConfiguration": {"LocationConstraint": "cn-north-4"}}]

    for race_code in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
        with monkeypatch.context() as mp:
            mp.setattr(
                fake_s3,
                "head_bucket",
                lambda **_kw: (_ for _ in ()).throw(
                    ClientError({"Error": {"Code": "404", "Message": "missing"}, "ResponseMetadata": {"HTTPStatusCode": 404}}, "HeadBucket")
                ),
            )
            mp.setattr(
                fake_s3,
                "create_bucket",
                lambda _code=race_code, **_kw: (_ for _ in ()).throw(
                    ClientError({"Error": {"Code": _code, "Message": "exists"}, "ResponseMetadata": {"HTTPStatusCode": 409}}, "CreateBucket")
                ),
            )
            private_blob_store.ensure_s3_bucket(_s3_settings(s3_bucket="race-bucket"))

    with monkeypatch.context() as mp:
        mp.setattr(
            fake_s3,
            "head_bucket",
            lambda **_kw: (_ for _ in ()).throw(
                ClientError({"Error": {"Code": "403", "Message": "Forbidden"}, "ResponseMetadata": {"HTTPStatusCode": 403}}, "HeadBucket")
            ),
        )
        with pytest.raises(ClientError):
            private_blob_store.ensure_s3_bucket(settings)


def test_in_memory_s3_client_protocol_contract() -> None:
    """验证测试桩本身忠实实现 MD5 ETag、Range、If-None-Match 304、批量删除与标准 ClientError。"""
    client = InMemoryS3Client(initial_buckets=())
    with pytest.raises(ClientError) as exc_info:
        client.get_object(Bucket="missing-bucket", Key="k")
    assert exc_info.value.response["Error"]["Code"] == "NoSuchBucket"

    client.create_bucket(Bucket="b1")
    payload = b"0123456789abcdef"
    put_res = client.put_object(Bucket="b1", Key="dir/a.bin", Body=payload, ServerSideEncryption="AES256")
    expected_etag = f'"{hashlib.md5(payload).hexdigest()}"'
    assert put_res["ETag"] == expected_etag

    with pytest.raises(ClientError) as not_mod:
        client.get_object(Bucket="b1", Key="dir/a.bin", IfNoneMatch=expected_etag)
    assert not_mod.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304

    part = client.get_object(Bucket="b1", Key="dir/a.bin", Range="bytes=4-9")
    assert part["ResponseMetadata"]["HTTPStatusCode"] == 206
    assert part["Body"].read() == b"456789"
    assert part["ContentRange"] == f"bytes 4-9/{len(payload)}"

    client.put_object(Bucket="b1", Key="dir/b.bin", Body=b"b")
    del_res = client.delete_objects(Bucket="b1", Delete={"Objects": [{"Key": "dir/a.bin"}, {"Key": "dir/b.bin"}]})
    assert {item["Key"] for item in del_res["Deleted"]} == {"dir/a.bin", "dir/b.bin"}
    with pytest.raises(ClientError) as missing_get:
        client.get_object(Bucket="b1", Key="dir/a.bin")
    assert missing_get.value.response["Error"]["Code"] == "NoSuchKey"
    with pytest.raises(ClientError) as missing_head:
        client.head_object(Bucket="b1", Key="dir/a.bin")
    assert missing_head.value.response["Error"]["Code"] == "404"

    with pytest.raises(ClientError) as missing_cors:
        client.get_bucket_cors(Bucket="b1")
    assert missing_cors.value.response["Error"]["Code"] == "NoSuchCORSConfiguration"
    assert missing_cors.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    cors_rules = [{"AllowedOrigins": ["https://app.example.com"], "AllowedMethods": ["PUT", "GET", "HEAD"]}]
    client.put_bucket_cors(Bucket="b1", CORSConfiguration={"CORSRules": cors_rules})
    got_cors = client.get_bucket_cors(Bucket="b1")
    assert got_cors["CORSRules"] == cors_rules

    presigned = client.generate_presigned_url(
        "put_object",
        Params={"Bucket": "b1", "Key": "dir/upload.bin", "ContentType": "application/octet-stream"},
        ExpiresIn=900,
        HttpMethod="PUT",
    )
    assert presigned == "https://s3.test/b1/dir/upload.bin?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires=900"
    assert len(client.presign_calls) == 1
    assert client.presign_calls[0]["ClientMethod"] == "put_object"


@pytest.mark.anyio
async def test_s3_writes_do_not_force_sse_s3_header(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """回归：RustFS / 未配 KMS 的自建 S3 拒绝每对象 SSE-S3 AES256 头，写入路径不得硬编码该请求头。"""
    settings = _s3_settings()
    fake_s3 = InMemoryS3Client(initial_buckets=(settings.s3_bucket,))
    monkeypatch.setattr(private_blob_store, "_get_s3_client", lambda *_a, **_kw: fake_s3)

    src = tmp_path / "sample.bin"
    src.write_bytes(b"hello-rustfs")
    await private_blob_store.store_blob("a" * 32, src, settings=settings)
    await private_blob_store.write_bytes_blob("b" * 32, b"skill-zip-bytes", settings=settings)

    assert fake_s3.encryption == []
