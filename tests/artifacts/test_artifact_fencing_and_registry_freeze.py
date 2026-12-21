# -*- coding: utf-8 -*-
"""计划 1B + 5G 回归：artifacts/store.py AgentRun 完整世代围栏（tenant_id/id/worker_id/lease_epoch/lease_token/version）与产物注册表冻结。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentRun
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.core.registry import (
    freeze_plugin_registries as freeze_artifact_access_registries,
    freeze_plugin_registries as freeze_artifact_registries,
    freeze_plugin_registries as freeze_artifact_retention_registry,
    freeze_plugin_registries as freeze_blob_gc_registry,
    is_plugin_registries_frozen as is_artifact_access_registries_frozen,
    is_plugin_registries_frozen as is_artifact_registries_frozen,
    is_plugin_registries_frozen as is_artifact_retention_registry_frozen,
    is_plugin_registries_frozen as is_blob_gc_registry_frozen,
    unfreeze_plugin_registries as unfreeze_artifact_access_registries,
    unfreeze_plugin_registries as unfreeze_artifact_registries,
    unfreeze_plugin_registries as unfreeze_artifact_retention_registry,
    unfreeze_plugin_registries as unfreeze_blob_gc_registry,
)
from app.services.artifacts.access import (
    register_artifact_access_provider,
    register_run_artifact_access_provider,
    register_scoped_artifact_ids_provider,
    unregister_artifact_access_provider,
    unregister_run_artifact_access_provider,
    unregister_scoped_artifact_ids_provider,
)
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    register_blob_gc_provider,
    unregister_blob_gc_provider,
)
from app.services.artifacts.codecs import ArtifactValidationError
from app.services.artifacts.store import (
    register_artifact_retention_provider,
    stage_generated_artifact,
    unregister_artifact_retention_provider,
)
from tests.support.v2 import create_test_sqlite_engine


@pytest.mark.anyio
async def test_stage_generated_artifact_enforces_full_lease_epoch_fence(tmp_path: Path, fake_s3: Any) -> None:
    """immediate_ready=True 写 AgentRun 必须受 (tenant_id, id, worker_id, lease_epoch, lease_token, version) 完整世代围栏保护。"""
    del fake_s3
    engine = create_test_sqlite_engine(tmp_path / "artifact-fence.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = ArtifactStorageSettings()
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="tester", password="x", role="admin"))
            created = await create_run(db, 1, input_text="fence test")
            claimed = await claim_run(db, created.id, worker_id="worker-a")
            claimed.lease_epoch = 2
            claimed.lease_token = "2:tok-live"
            claimed.version = 5
            run_id = claimed.id

        # 1) 旧世代 expected_lease_epoch=1 必须被围栏拒绝，不推进 version 也不落盘 Artifact
        with pytest.raises(ArtifactValidationError, match="运行授权已失效"):
            await stage_generated_artifact(
                sessions,
                run_id,
                1,
                "2:tok-live",
                "report.md",
                b"# stale epoch",
                publish_ready=True,
                expected_lease_epoch=1,
                settings=settings,
            )

        async with sessions() as db:
            run_after_reject = await db.get(AgentRun, run_id)
            assert run_after_reject is not None
            assert run_after_reject.version == 5
            artifacts = list((await db.scalars(select(Artifact).where(Artifact.run_id == run_id))).all())
            assert artifacts == []

        # 2) 合法世代 expected_lease_epoch=2 通过围栏，推进 version 5 -> 6 并发布 READY 交付物
        art = await stage_generated_artifact(
            sessions,
            run_id,
            1,
            "2:tok-live",
            "report.md",
            b"# valid epoch",
            publish_ready=True,
            expected_lease_epoch=2,
            settings=settings,
        )
        assert art.filename == "report.md"
        async with sessions() as db:
            run_after_ok = await db.get(AgentRun, run_id)
            assert run_after_ok is not None
            assert run_after_ok.version == 6
    finally:
        await engine.dispose()


def test_artifact_registries_freeze_and_unfreeze() -> None:
    """artifacts/{access,blob,store} 插件注册表支持粒度与聚合 freeze/unfreeze，冻结后所有写操作抛 RuntimeError。"""

    async def _dummy_provider(*_args: Any, **_kwargs: Any) -> Any:
        return set()

    try:
        assert is_artifact_registries_frozen() is False

        freeze_artifact_registries()
        assert is_artifact_access_registries_frozen() is True
        assert is_blob_gc_registry_frozen() is True
        assert is_artifact_retention_registry_frozen() is True
        assert is_artifact_registries_frozen() is True

        with pytest.raises(RuntimeError, match="已冻结"):
            register_artifact_access_provider("t", _dummy_provider)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_artifact_access_provider("t")
        with pytest.raises(RuntimeError, match="已冻结"):
            register_run_artifact_access_provider("t", _dummy_provider)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_run_artifact_access_provider("t")
        with pytest.raises(RuntimeError, match="已冻结"):
            register_scoped_artifact_ids_provider("t", _dummy_provider)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_scoped_artifact_ids_provider("t")
        with pytest.raises(RuntimeError, match="已冻结"):
            register_blob_gc_provider(SANDBOX_BLOB_NAMESPACE, _dummy_provider)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_blob_gc_provider(SANDBOX_BLOB_NAMESPACE)
        with pytest.raises(RuntimeError, match="已冻结"):
            register_artifact_retention_provider("t", _dummy_provider)
        with pytest.raises(RuntimeError, match="已冻结"):
            unregister_artifact_retention_provider("t")

        unfreeze_artifact_registries()
        assert is_artifact_registries_frozen() is False

        # 统一单源冻结/解冻入口验证
        freeze_artifact_access_registries()
        assert is_artifact_access_registries_frozen() is True
        assert is_artifact_registries_frozen() is True
        unfreeze_artifact_access_registries()

        freeze_blob_gc_registry()
        assert is_blob_gc_registry_frozen() is True
        unfreeze_blob_gc_registry()

        freeze_artifact_retention_registry()
        assert is_artifact_retention_registry_frozen() is True
        unfreeze_artifact_retention_registry()

        register_artifact_retention_provider("_test_freeze_probe", _dummy_provider)
        unregister_artifact_retention_provider("_test_freeze_probe")
    finally:
        unfreeze_artifact_registries()
