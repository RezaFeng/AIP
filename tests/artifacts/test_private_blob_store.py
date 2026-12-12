# -*- coding: utf-8 -*-
"""验证私有 S3 兼容对象存储与本地迁移清理。"""

import asyncio
import hashlib
import io
from pathlib import Path
from types import SimpleNamespace

from botocore.exceptions import ClientError
from fastapi import UploadFile
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.v2 import artifacts as artifact_api
from app.ops import migrate_local_artifacts_to_s3
from app.core.config import get_config
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base
import app.services.artifacts.blob as private_blob_store
import app.services.artifacts.codecs as artifact_codecs
from app.services.artifacts.store import prune_artifacts
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from tests.support.artifacts import MemoryS3, save_test_upload as save_upload, seed_ready_generated_artifact as publish_generated_artifact


@pytest.fixture(autouse=True)
def _reset_s3_client_cache():
    private_blob_store.clear_s3_client_cache()
    yield
    private_blob_store.clear_s3_client_cache()


def _s3_settings(root: Path, **overrides) -> ArtifactStorageSettings:
    return ArtifactStorageSettings(
        storage_dir=str(root),
        storage_backend="s3",
        s3_bucket="private-test",
        s3_endpoint_url="",
        s3_region="",
        s3_access_key_id="test",
        s3_secret_access_key="secret",
        s3_prefix="y-point/artifacts/",
        **overrides,
    )


def _patch_s3_config(monkeypatch: pytest.MonkeyPatch, root: Path) -> None:
    cfg = get_config()
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_DIR", str(root))
    monkeypatch.setattr(cfg, "ARTIFACT_STORAGE_BACKEND", "s3")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_BUCKET", "private-test")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_ENDPOINT_URL", "")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_REGION", "")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_ACCESS_KEY_ID", "test")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setattr(cfg, "ARTIFACT_S3_PREFIX", "y-point/artifacts/")


def test_s3_artifact_lifecycle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """对象上传、受控下载、产物发布和失联对象清理共用随机键。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：对象上传、受控下载、产物发布和失联对象清理共用随机键。"""
        fake = MemoryS3()
        root = tmp_path / "staging"
        root.mkdir(mode=0o700)
        s3_settings = _s3_settings(root)
        _patch_s3_config(monkeypatch, root)
        monkeypatch.setattr(private_blob_store.boto3, "client", lambda *args, **kwargs: fake)
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 's3-artifacts.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="s3-owner", password="not-used", role="user", status=1, is_deleted=0))
                uploaded, local = await save_upload(UploadFile(file=io.BytesIO(b"private input"), filename="input.txt"), 1, root, settings=s3_settings)
                assert not local.exists() and fake.objects[f"y-point/artifacts/{uploaded.storage_key}"] == b"private input"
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
            generated = await publish_generated_artifact(sessions, run.id, "export", "export.txt", b"export", root, settings=s3_settings)
            assert fake.objects[f"y-point/artifacts/{generated.storage_key}"] == b"export"
            assert await private_blob_store.read_blob(root, generated.storage_key, max_bytes=6, settings=s3_settings) == b"export"
            with pytest.raises(ValueError, match="读取限制"):
                await private_blob_store.read_blob(root, generated.storage_key, max_bytes=3, settings=s3_settings)
            assert fake.encryption == ["AES256", "AES256"]
            invalid_retention = _s3_settings(root, retention_days=0)
            before = dict(fake.objects)
            with pytest.raises(artifact_codecs.ArtifactValidationError, match="保留天数"):
                await save_upload(UploadFile(file=io.BytesIO(b"invalid retention"), filename="bad.txt"), 1, root, settings=invalid_retention)
            assert fake.objects == before
            assert not list(root.iterdir())
            fake.objects[f"y-point/artifacts/{'a' * 32}"] = b"orphan"
            fake.objects["other-service/" + "b" * 32] = b"keep"
            expired, orphaned = await prune_artifacts(sessions, root, settings=s3_settings)
            assert expired == 0 and orphaned == 1 and f"y-point/artifacts/{'a' * 32}" not in fake.objects
            assert "other-service/" + "b" * 32 in fake.objects
            async with sessions() as db:
                await artifact_api.delete_artifact_route(uploaded.id, actor=SimpleNamespace(id=1), db=db)
            assert f"y-point/artifacts/{uploaded.storage_key}" not in fake.objects
            with monkeypatch.context() as patcher:

                def fail_delete(**_kwargs):
                    """模拟远端对象删除失败，以验证原始异常和清理补偿。"""
                    raise ClientError(
                        {
                            "Error": {
                                "Code": "ServiceUnavailable",
                                "Message": "unavailable",
                            },
                        },
                        "DeleteObject",
                    )

                patcher.setattr(fake, "delete_object", fail_delete)
                async with sessions() as db:
                    await artifact_api.delete_artifact_route(generated.id, actor=SimpleNamespace(id=1), db=db)
                    assert (await db.get(Artifact, generated.id)).state == "deleted"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_s3_orphan_scan_paginates(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """前一页只有被引用对象时仍继续寻找后续页的孤儿对象。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：前一页只有被引用对象时仍继续寻找后续页的孤儿对象。"""
        fake = MemoryS3()
        root = tmp_path / "staging"
        root.mkdir(mode=0o700)
        s3_settings = _s3_settings(root)
        monkeypatch.setattr(private_blob_store.boto3, "client", lambda *args, **kwargs: fake)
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
            fake.objects[f"y-point/artifacts/{'0' * 32}"] = b"first"
            fake.objects[f"y-point/artifacts/{'a' * 32}"] = b"second"
            fake.objects[f"y-point/artifacts/{'b' * 32}"] = b"third"
            fake.objects[f"y-point/artifacts/{'c' * 32}"] = b"fourth"
            fake.objects["other-service/" + "c" * 32] = b"untouched"
            expired, orphaned = await prune_artifacts(sessions, root, limit=2, settings=s3_settings)
            assert (expired, orphaned) == (0, 2)
            assert len(fake.list_calls) == 2
            assert fake.list_calls[1]["ContinuationToken"] == f"y-point/artifacts/{'a' * 32}"
            assert {key[-32:] for key in fake.objects if key.startswith("y-point/artifacts/")} == {"0" * 32, "a" * 32}
            assert "other-service/" + "c" * 32 in fake.objects
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_migrate_local_artifacts_is_verified_and_repeatable(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """摘要不一致时停止；修复后重跑跳过已验证的远端文件。"""

    async def exercise() -> None:
        """在隔离环境执行异步场景：摘要不一致时停止；修复后重跑跳过已验证的远端文件。"""
        fake = MemoryS3()
        root = tmp_path / "existing-files"
        root.mkdir(mode=0o700)
        s3_settings = _s3_settings(root)
        monkeypatch.setattr(private_blob_store.boto3, "client", lambda *args, **kwargs: fake)
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'migration.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        first, second = "1" * 32, "2" * 32
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                for index, key in enumerate((first, second), start=1):
                    content = f"file-{index}".encode()
                    (root / key).write_bytes(content)
                    db.add(
                        Artifact(
                            id=f"00000000-0000-4000-8000-{index:012d}",
                            owner_id=1,
                            filename=f"{index}.txt",
                            media_type="text/plain",
                            byte_size=len(content),
                            sha256=hashlib.sha256(content).hexdigest(),
                            storage_key=key,
                            source="upload",
                            state="ready",
                            status=1,
                            is_deleted=0,
                        ),
                    )
            (root / second).write_bytes(b"damaged")
            with pytest.raises(artifact_codecs.ArtifactValidationError, match="本地文件摘要不一致"):
                await migrate_local_artifacts_to_s3(sessions, root, batch_size=1, settings=s3_settings)
            assert fake.objects == {
                f"y-point/artifacts/{first}": b"file-1",
            }
            (root / second).write_bytes(b"file-2")
            assert await migrate_local_artifacts_to_s3(sessions, root, batch_size=1, settings=s3_settings) == (1, 1)
            assert await migrate_local_artifacts_to_s3(sessions, root, batch_size=1, settings=s3_settings) == (0, 2)
            fake.objects[f"y-point/artifacts/{first}"] = b"damaged"
            with pytest.raises(artifact_codecs.ArtifactValidationError, match="远端文件摘要不一致"):
                await migrate_local_artifacts_to_s3(sessions, root, batch_size=1, settings=s3_settings)
            assert (root / first).read_bytes() == b"file-1"
        finally:
            await engine.dispose()

    asyncio.run(exercise())
