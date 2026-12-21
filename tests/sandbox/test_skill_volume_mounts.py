# -*- coding: utf-8 -*-
"""验证只读 Skill CAS 卷零拷贝挂载、OpenSandbox Volume 组装与同会话 Skill 变更重建保留工作区。"""

from collections.abc import Sequence
from decimal import Decimal
import io
import os
from pathlib import Path
import re
import stat
import time
import zipfile

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.tool import SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.models.skill import Skill, SkillVersion
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import ComputeInstanceStatus, SandboxExecResult
from app.services.sandbox.mounts import SandboxSkillMount, resolve_mount_plan
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend, _sanitize_metadata_label
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    prune_local_tool_directories,
    register_referenced_skill_hash_loader,
    register_sandbox_skill_mount_loader,
)
from app.services.skills.bindings import load_referenced_skill_package_hashes
from app.services.skills.package import materialize_package_cache
from tests.support.sandbox import InMemorySandboxFiles
from tests.support.v2 import create_test_sqlite_engine


def _make_zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("SKILL.md", "---\nname: demo-skill\ndescription: demo\n---\n# Demo\n")
        zf.writestr("scripts/run.py", "print('ok')\n")
    return buf.getvalue()


def test_materialize_package_cache_uses_world_readable_traversable_permissions(tmp_path: Path) -> None:
    """CAS 根目录须为 0755、版本目录 0555、文件 0444，确保沙箱内 UID 10001 可只读遍历。"""
    digest = "a" * 64
    target = materialize_package_cache(digest, _make_zip_bytes(), storage_dir=str(tmp_path))
    assert stat.S_IMODE(target.parent.stat().st_mode) == 0o755
    assert stat.S_IMODE(target.stat().st_mode) == 0o555
    assert stat.S_IMODE((target / "SKILL.md").stat().st_mode) == 0o444
    assert stat.S_IMODE((target / "scripts").stat().st_mode) == 0o555


def test_opensandbox_backend_builds_readonly_pvc_subpath_volumes(tmp_path: Path) -> None:
    """OpenSandboxBackend 按授权 Skill 构建只读 PVC+subPath Volume 列表。"""
    settings = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        skill_cache_volume="y-point-skill-cache",
    )
    backend = OpenSandboxBackend(settings)
    assert backend.supports_native_skill_mounts is True

    mounts = [
        SandboxSkillMount(
            name="beta-skill",
            content_hash="b" * 64,
            host_dir=tmp_path / ("b" * 64),
            volume_sub_path=f"packages/{'b' * 64}",
        ),
        SandboxSkillMount(
            name="alpha-skill",
            content_hash="a" * 64,
            host_dir=tmp_path / ("a" * 64),
            volume_sub_path=f"packages/{'a' * 64}",
        ),
    ]
    volumes = backend._build_skill_volumes(mounts)
    assert len(volumes) == 2
    assert volumes[0].mount_path == "/skills/alpha-skill"
    assert volumes[0].read_only is True
    assert volumes[0].sub_path == f"packages/{'a' * 64}"
    assert volumes[0].pvc is not None and volumes[0].pvc.claim_name == "y-point-skill-cache"
    assert volumes[0].pvc.create_if_not_exists is False
    assert volumes[1].mount_path == "/skills/beta-skill"

    no_vol_backend = OpenSandboxBackend(CodeSandboxSettings(backend="opensandbox", service_url="http://sandbox:8090"))
    assert no_vol_backend.supports_native_skill_mounts is False
    assert no_vol_backend._build_skill_volumes(mounts) == []


class _NativeMountFakeStorage(InMemorySandboxFiles):
    def __init__(self) -> None:
        super().__init__()
        self.write_skill_calls = 0

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        self.write_skill_calls += 1
        return await super().write_skill_file(rel_path, data)


class _NativeMountFakeInstance:
    def __init__(self, instance_id: str, registry: dict[str, "_NativeMountFakeInstance"], skill_mounts: Sequence[SandboxSkillMount]) -> None:
        self.instance_id = instance_id
        self._registry = registry
        self.skill_mounts = list(skill_mounts)
        self.destroyed = False

    async def execute(self, request) -> SandboxExecResult:
        del request
        return SandboxExecResult(0, "", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(self.instance_id, "opensandbox", "stopped" if self.destroyed else "running")

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.instance_id, None)


class _NativeMountFakeBackend:
    backend_name = "opensandbox"
    supports_native_skill_mounts = True
    supports_background_commands = True

    def __init__(self) -> None:
        self.instances: dict[str, _NativeMountFakeInstance] = {}
        self.storages: dict[str, _NativeMountFakeStorage] = {}
        self.created: list[tuple[_NativeMountFakeInstance, _NativeMountFakeStorage]] = []

    @property
    def capabilities(self):
        from app.services.sandbox.mounts import BackendCapabilities

        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=True,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    async def provision(self, mount_plan, identity=None, *, ttl_seconds: int = 1800) -> _NativeMountFakeInstance:
        del identity, ttl_seconds
        sid = f"sbx-native-{len(self.created) + 1}"
        inst = _NativeMountFakeInstance(sid, self.instances, mount_plan.skill_mounts)
        storage = _NativeMountFakeStorage()
        self.instances[sid] = inst
        self.storages[sid] = storage
        self.created.append((inst, storage))
        return inst

    async def connect(self, instance_id: str, **_kw: object) -> _NativeMountFakeInstance | None:
        inst = self.instances.get(instance_id)
        return None if (inst is None or inst.destroyed) else inst

    def open_workspace_storage(self, instance: _NativeMountFakeInstance, *, scope_key=None, lock_registry=None) -> _NativeMountFakeStorage:
        del scope_key, lock_registry
        return self.storages[instance.instance_id]

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


@pytest.mark.anyio
async def test_session_manager_native_skill_mounts_zero_copy_and_rebuild_on_change(tmp_path: Path) -> None:
    """原生只读卷挂载零 write_skill_file 拷贝；同会话 Skill 版本变更时重建沙箱并无损恢复 /workspace。"""
    engine = create_test_sqlite_engine(tmp_path / "native-mounts.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-mount", owner_id=1, agent_id=1, thread_id="t-mount", title="mount-test"))

    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            skill_cache_volume="y-point-skill-cache",
            storage_dir=str(tmp_path / "cache"),
        ),
    )
    current_mounts: list[SandboxSkillMount] = [SandboxSkillMount("demo-skill", "1" * 64, tmp_path / "s1", f"packages/{'1' * 64}")]

    async def _loader(_sessions, _run_id: str, _owner_id: int, _settings: AppSettings) -> list[SandboxSkillMount]:
        return list(current_mounts)

    from app.services.sandbox import lifecycle as sessions_mod

    prev_loader = sessions_mod._SANDBOX_SKILL_MOUNT_LOADER.capture()
    register_sandbox_skill_mount_loader(_loader)
    backend = _NativeMountFakeBackend()
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run1 = await create_run(
                db,
                1,
                input_text="step 1",
                agent_id=1,
                session_id="s-mount",
                thread_id="t-mount",
                agent_config_version=1,
                agent_system_prompt="",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )
            claimed1 = await claim_run(db, run1.id)

        handle1 = await manager.acquire_for_run(sessions, claimed1, settings)
        assert len(backend.created) == 1
        assert backend.created[0][1].write_skill_calls == 0
        assert [m.content_hash for m in backend.created[0][0].skill_mounts] == ["1" * 64]
        await handle1.storage.write_bytes("report.txt", b"keep-me")

        # 同一 Skill 指纹再次获取：直接复用热沙箱，不重建
        handle1_again = await manager.acquire_for_run(sessions, claimed1, settings)
        assert handle1_again.compute.instance_id == handle1.compute.instance_id
        assert len(backend.created) == 1

        # Skill 升级至新版本：自动导出 /workspace -> 重建带新卷的沙箱 -> 恢复 /workspace
        current_mounts[:] = [SandboxSkillMount("demo-skill", "2" * 64, tmp_path / "s2", f"packages/{'2' * 64}")]
        handle2 = await manager.acquire_for_run(sessions, claimed1, settings)
        assert len(backend.created) == 2
        assert backend.created[0][0].destroyed is True
        assert backend.created[1][1].write_skill_calls == 0
        assert [m.content_hash for m in backend.created[1][0].skill_mounts] == ["2" * 64]
        assert await handle2.storage.read_bytes("report.txt") == b"keep-me"
    finally:
        sessions_mod._SANDBOX_SKILL_MOUNT_LOADER.restore(prev_loader)
        await manager.aclose()
        await engine.dispose()


_K8S_LABEL_VALUE_RE = re.compile(r"^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$")


def test_sanitize_metadata_label_enforces_k8s_rules_and_avoids_collisions() -> None:
    """OpenSandbox metadata 标签必须满足 K8s label 规则，且不同原始 scope 不碰撞。"""
    samples = [
        "t1:u1:session:83d1780c-3402-48c5-b281-e45c1e93d372",
        "t1:u1:session:" + "x" * 90,
        ":::",
        "---leading-and-trailing---",
        "smoke-ro-mount",
        "t1:u1",
        "t1-u1",
    ]
    for raw in samples:
        out = _sanitize_metadata_label(raw)
        assert 1 <= len(out) <= 63, f"len={len(out)} for {raw!r} -> {out!r}"
        assert _K8S_LABEL_VALUE_RE.fullmatch(out), f"invalid label {out!r} for {raw!r}"

    assert _sanitize_metadata_label("smoke-ro-mount") == "smoke-ro-mount"
    assert _sanitize_metadata_label("t1:u1") != _sanitize_metadata_label("t1-u1")
    assert _sanitize_metadata_label("t1:u1:session:" + "a" * 80) != _sanitize_metadata_label("t1:u1:session:" + "a" * 79 + "b")


@pytest.mark.anyio
async def test_opensandbox_create_passes_sanitized_scope_metadata(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """带只读卷直建会话沙箱时，传给 OpenSandbox 的 metadata['y_point_scope'] 必须经过 K8s label 规范化。"""
    captured: dict[str, object] = {}

    class _FakeFiles:
        async def create_directories(self, entries: list[object]) -> None:
            del entries

    class _FakeSandbox:
        id = "sbx-meta-1"
        files = _FakeFiles()

    async def _fake_create(*args: object, **kwargs: object) -> _FakeSandbox:
        del args
        captured.update(kwargs)
        return _FakeSandbox()

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _fake_create)
    backend = OpenSandboxBackend(
        CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            skill_cache_volume="y-point-skill-cache",
        )
    )
    mount = SandboxSkillMount(
        name="demo-skill",
        content_hash="a" * 64,
        host_dir=tmp_path / ("a" * 64),
        volume_sub_path=f"packages/{'a' * 64}",
    )
    scope_key = "t1:u1:session:83d1780c-3402-48c5-b281-e45c1e93d372"
    cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        skill_cache_volume="y-point-skill-cache",
    )
    plan = resolve_mount_plan(
        tenant_id=1,
        scope_key=scope_key,
        workspace_mode="shared",
        settings=cs,
        skill_mounts=[mount],
        backend_capabilities=backend.capabilities,
    )
    inst = await backend.provision(plan, ttl_seconds=600)
    assert inst.instance_id == "sbx-meta-1"
    meta = captured.get("metadata")
    assert isinstance(meta, dict)
    label = meta.get("y_point_scope")
    assert isinstance(label, str)
    assert label == _sanitize_metadata_label(scope_key)
    assert ":" not in label
    assert _K8S_LABEL_VALUE_RE.fullmatch(label)


@pytest.mark.anyio
async def test_prune_local_tool_directories_uses_mark_and_sweep_for_cas_skills(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """CAS Skill 目录应按可达性保护：保留活跃 Skill/在用沙箱挂载，仅清理无引用废弃包与 .tmp-* 残留。"""
    import app.services.sandbox.lifecycle as sessions_mod

    engine = create_test_sqlite_engine(tmp_path / "cas_gc.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    storage_dir = tmp_path / "sandbox-cache"
    packages_dir = storage_dir / "packages"
    packages_dir.mkdir(parents=True, mode=0o755)

    active_db_hash = "a" * 64
    deleted_but_mounted_hash = "b" * 64
    unreferenced_deleted_hash = "c" * 64
    orphan_unknown_hash = "d" * 64

    old_ts = time.time() - 3600
    dirs = {
        "active_db": packages_dir / active_db_hash,
        "mounted": packages_dir / deleted_but_mounted_hash,
        "deleted_unused": packages_dir / unreferenced_deleted_hash,
        "unknown": packages_dir / orphan_unknown_hash,
        "tmp_crash": packages_dir / ".tmp-crash-123",
    }
    for d in dirs.values():
        d.mkdir(parents=True, mode=0o755)
        os.utime(d, (old_ts, old_ts))

    async with sessions.begin() as db:
        active_skill = Skill(owner_id=1, name="active-skill", description="ok", enabled=True, current_version=1, is_deleted=0)
        deleted_skill = Skill(owner_id=1, name="deleted-skill", description="old", enabled=False, current_version=1, is_deleted=1)
        db.add_all([active_skill, deleted_skill])
        await db.flush()
        db.add_all(
            [
                SkillVersion(
                    skill_id=active_skill.id,
                    version=1,
                    description="ok",
                    content_hash=active_db_hash,
                    package_artifact_id="art-active",
                    manifest=[],
                    is_deleted=0,
                ),
                SkillVersion(
                    skill_id=deleted_skill.id,
                    version=1,
                    description="old-mounted",
                    content_hash=deleted_but_mounted_hash,
                    package_artifact_id="art-mounted",
                    manifest=[],
                    is_deleted=0,
                ),
                SkillVersion(
                    skill_id=deleted_skill.id,
                    version=2,
                    description="old-unused",
                    content_hash=unreferenced_deleted_hash,
                    package_artifact_id="art-unused",
                    manifest=[],
                    is_deleted=0,
                ),
                SandboxLease(
                    scope_key="t1:u1:session:mounted",
                    owner_id=1,
                    session_id="s-mounted",
                    provider="opensandbox",
                    sandbox_id="sbx-mounted",
                    state=SandboxLeaseState.ACTIVE,
                    synced_inputs={"skill_mount:deleted-skill": {"content_hash": deleted_but_mounted_hash}},
                ),
            ]
        )

    settings = CodeSandboxSettings(storage_dir=str(storage_dir), resource_grace_seconds=60)
    try:
        # 1) 未注册 skill loader 时的 fail-safe：仅清理 .tmp-*，不误删任何 64 位 CAS 目录
        monkeypatch.setattr(sessions_mod._REFERENCED_SKILL_HASH_LOADER, "_value", None)
        res_unregistered = await prune_local_tool_directories(sessions, settings=settings)
        assert res_unregistered["directories"] == 1
        assert not dirs["tmp_crash"].exists()
        assert dirs["active_db"].exists()
        assert dirs["mounted"].exists()
        assert dirs["deleted_unused"].exists()
        assert dirs["unknown"].exists()

        # 2) 注册真实 DB 引用查询器后：保护活跃 Skill 与在用沙箱挂载，清理无引用废弃包
        tmp_crash_2 = packages_dir / ".tmp-crash-456"
        tmp_crash_2.mkdir(parents=True, mode=0o755)
        os.utime(tmp_crash_2, (old_ts, old_ts))

        register_referenced_skill_hash_loader(load_referenced_skill_package_hashes)
        res_registered = await prune_local_tool_directories(sessions, settings=settings)
        assert res_registered["directories"] == 3
        assert dirs["active_db"].exists()
        assert dirs["mounted"].exists()
        assert not dirs["deleted_unused"].exists()
        assert not dirs["unknown"].exists()
        assert not tmp_crash_2.exists()
    finally:
        await engine.dispose()
