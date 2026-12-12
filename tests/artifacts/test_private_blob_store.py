# -*- coding: utf-8 -*-
"""验证纯 S3 兼容对象存储生命周期、分页 GC、桶自动创建与内存 S3 桩协议契约。"""

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import io
from pathlib import Path
from types import SimpleNamespace

from botocore.exceptions import ClientError
from fastapi import UploadFile
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.v2 import artifacts as artifact_api
from app.core.config import get_config
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base
import app.services.artifacts.blob as private_blob_store
import app.services.artifacts.codecs as artifact_codecs
from app.services.artifacts.store import prune_artifacts
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from tests.support.artifacts import save_test_upload as save_upload, seed_ready_generated_artifact as publish_generated_artifact
from tests.support.s3 import InMemoryS3Client


def _s3_settings(**overrides) -> ArtifactStorageSettings:
    params = {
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


def test_s3_artifact_lifecycle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fake_s3: InMemoryS3Client) -> None:
    """对象上传、受控下载、产物发布和失联对象清理共用随机键，无本地落盘残留。"""

    async def exercise() -> None:
        s3_settings = _s3_settings()
        _patch_s3_config(monkeypatch)
        private_blob_store.ensure_s3_bucket(s3_settings)
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 's3-artifacts.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="s3-owner", password="not-used", role="user", status=1, is_deleted=0))
                uploaded = await save_upload(UploadFile(file=io.BytesIO(b"private input"), filename="input.txt"), 1, settings=s3_settings)
                assert fake_s3.get_bytes("private-test", f"y-point/artifacts/{uploaded.storage_key}") == b"private input"
                db.add(uploaded)
                run = await create_run(db, 1, input_text="生成产物")
                claimed = await claim_run(db, run.id)
                await complete_run(db, run.id, claimed.lease_token, final_text="完成")
            async with sessions() as db:
                response = await artifact_api.download_artifact_route(
                    uploaded.id,
                    request=SimpleNamespace(headers={}),
                    disposition="attachment",
                    actor=SimpleNamespace(id=1),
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
                await artifact_api.delete_artifact_route(uploaded.id, actor=SimpleNamespace(id=1), db=db)
            assert not fake_s3.exists("private-test", f"y-point/artifacts/{uploaded.storage_key}")

            with monkeypatch.context() as patcher:

                def fail_delete(**_kwargs):
                    raise ClientError(
                        {"Error": {"Code": "ServiceUnavailable", "Message": "unavailable"}},
                        "DeleteObject",
                    )

                patcher.setattr(fake_s3, "delete_object", fail_delete)
                async with sessions() as db:
                    await artifact_api.delete_artifact_route(generated.id, actor=SimpleNamespace(id=1), db=db)
                    assert (await db.get(Artifact, generated.id)).state == "deleted"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_s3_orphan_scan_paginates(tmp_path: Path, fake_s3: InMemoryS3Client) -> None:
    """前一页只有被引用对象时仍继续寻找后续页的孤儿对象。"""

    async def exercise() -> None:
        s3_settings = _s3_settings()
        private_blob_store.ensure_s3_bucket(s3_settings)
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'paginated.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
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

    asyncio.run(exercise())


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

    # 第二次调用命中 head_bucket 200，不再重复 create_bucket
    private_blob_store.ensure_s3_bucket(settings)
    assert fake_s3.create_bucket_calls == ["fresh-rustfs-bucket"]

    # 非 us-east-1 区域传入 LocationConstraint
    captured_kwargs: list[dict] = []
    orig_create = fake_s3.create_bucket

    def spy_create(**kwargs):
        captured_kwargs.append(dict(kwargs))
        return orig_create(**kwargs)

    monkeypatch.setattr(fake_s3, "create_bucket", spy_create)
    cn_settings = _s3_settings(s3_bucket="cn-bucket", s3_region="cn-north-4")
    private_blob_store.ensure_s3_bucket(cn_settings)
    assert captured_kwargs == [{"Bucket": "cn-bucket", "CreateBucketConfiguration": {"LocationConstraint": "cn-north-4"}}]

    # 并发建桶冲突（BucketAlreadyOwnedByYou / BucketAlreadyExists）幂等吞掉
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

    # 非 404 错误（如 403 AccessDenied）必须原样抛出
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

    # If-None-Match -> 304
    with pytest.raises(ClientError) as not_mod:
        client.get_object(Bucket="b1", Key="dir/a.bin", IfNoneMatch=expected_etag)
    assert not_mod.value.response["ResponseMetadata"]["HTTPStatusCode"] == 304

    # Range -> 206
    part = client.get_object(Bucket="b1", Key="dir/a.bin", Range="bytes=4-9")
    assert part["ResponseMetadata"]["HTTPStatusCode"] == 206
    assert part["Body"].read() == b"456789"
    assert part["ContentRange"] == f"bytes 4-9/{len(payload)}"

    # delete_objects + NoSuchKey / HeadObject 404
    client.put_object(Bucket="b1", Key="dir/b.bin", Body=b"b")
    del_res = client.delete_objects(Bucket="b1", Delete={"Objects": [{"Key": "dir/a.bin"}, {"Key": "dir/b.bin"}]})
    assert {item["Key"] for item in del_res["Deleted"]} == {"dir/a.bin", "dir/b.bin"}
    with pytest.raises(ClientError) as missing_get:
        client.get_object(Bucket="b1", Key="dir/a.bin")
    assert missing_get.value.response["Error"]["Code"] == "NoSuchKey"
    with pytest.raises(ClientError) as missing_head:
        client.head_object(Bucket="b1", Key="dir/a.bin")
    assert missing_head.value.response["Error"]["Code"] == "404"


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
    await private_blob_store.write_derived_bytes("c" * 64, "txt", b"derived", settings=settings)

    assert fake_s3.encryption == []
