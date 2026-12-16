# -*- coding: utf-8 -*-
"""验证只读 Skill CAS 卷零拷贝挂载、OpenSandbox Volume 组装与同会话 Skill 变更重建保留工作区。"""

from collections.abc import Sequence
from decimal import Decimal
import io
from pathlib import Path
import stat
import zipfile

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.session import AgentSession
from app.services.runs.lifecycle import claim_run, create_run
from app.services.sandbox.contract import SandboxSkillMount, build_safe_tar_gz, extract_safe_tar_gz
from app.services.sandbox.opensandbox import OpenSandboxBackend
from app.services.sandbox.sessions import SandboxSessionManager, register_sandbox_skill_mount_loader
from app.services.skills.package import materialize_package_cache
from tests.support.sandbox import InMemorySandboxFiles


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


class _NativeMountFakeInstance(InMemorySandboxFiles):
    def __init__(self, sandbox_id: str, registry: dict[str, "_NativeMountFakeInstance"], skill_mounts: Sequence[SandboxSkillMount]) -> None:
        super().__init__()
        self.sandbox_id = sandbox_id
        self._registry = registry
        self.skill_mounts = list(skill_mounts)
        self.write_skill_calls = 0
        self.destroyed = False

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        self.write_skill_calls += 1
        return await super().write_skill_file(rel_path, data)

    async def export_workspace_tar(self) -> bytes:
        return build_safe_tar_gz(self.files)

    async def import_workspace_tar(self, archive: bytes) -> None:
        self.files.update(extract_safe_tar_gz(archive))

    async def renew(self, ttl_seconds: int) -> None:
        del ttl_seconds

    async def destroy(self) -> None:
        self.destroyed = True
        self._registry.pop(self.sandbox_id, None)


class _NativeMountFakeBackend:
    backend_name = "opensandbox"
    supports_native_skill_mounts = True

    def __init__(self) -> None:
        self.instances: dict[str, _NativeMountFakeInstance] = {}
        self.created: list[_NativeMountFakeInstance] = []

    async def create_session_sandbox(
        self,
        *,
        scope_key: str,
        ttl_seconds: int,
        skill_mounts: Sequence[SandboxSkillMount] = (),
    ) -> _NativeMountFakeInstance:
        del scope_key, ttl_seconds
        sid = f"sbx-native-{len(self.created) + 1}"
        inst = _NativeMountFakeInstance(sid, self.instances, skill_mounts)
        self.instances[sid] = inst
        self.created.append(inst)
        return inst

    async def connect_session_sandbox(self, sandbox_id: str) -> _NativeMountFakeInstance | None:
        inst = self.instances.get(sandbox_id)
        return None if (inst is None or inst.destroyed) else inst

    async def aclose(self) -> None:
        for inst in list(self.instances.values()):
            await inst.destroy()


@pytest.mark.anyio
async def test_session_manager_native_skill_mounts_zero_copy_and_rebuild_on_change(tmp_path: Path) -> None:
    """原生只读卷挂载零 write_skill_file 拷贝；同会话 Skill 版本变更时重建沙箱并无损恢复 /workspace。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'native-mounts.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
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
    current_mounts: list[SandboxSkillMount] = [
        SandboxSkillMount("demo-skill", "1" * 64, tmp_path / "s1", f"packages/{'1' * 64}")
    ]

    async def _loader(_sessions, _run_id: str, _owner_id: int, _settings: AppSettings) -> list[SandboxSkillMount]:
        return list(current_mounts)

    from app.services.sandbox import sessions as sessions_mod

    prev_loader = sessions_mod._SANDBOX_SKILL_MOUNT_LOADER
    register_sandbox_skill_mount_loader(_loader)
    backend = _NativeMountFakeBackend()
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        async with sessions.begin() as db:
            run1 = await create_run(
                db, 1, input_text="step 1", agent_id=1, session_id="s-mount", thread_id="t-mount",
                agent_config_version=1, agent_system_prompt="", agent_temperature=Decimal("1"), agent_max_output_tokens=1024,
            )
            claimed1 = await claim_run(db, run1.id)

        handle1 = await manager.acquire_for_run(sessions, claimed1, settings)
        assert len(backend.created) == 1
        assert backend.created[0].write_skill_calls == 0
        assert [m.content_hash for m in backend.created[0].skill_mounts] == ["1" * 64]
        await handle1.instance.write_file("report.txt", b"keep-me")

        # 同一 Skill 指纹再次获取：直接复用热沙箱，不重建
        handle1_again = await manager.acquire_for_run(sessions, claimed1, settings)
        assert handle1_again.instance.sandbox_id == handle1.instance.sandbox_id
        assert len(backend.created) == 1

        # Skill 升级至新版本：自动导出 /workspace -> 重建带新卷的沙箱 -> 恢复 /workspace
        current_mounts[:] = [
            SandboxSkillMount("demo-skill", "2" * 64, tmp_path / "s2", f"packages/{'2' * 64}")
        ]
        handle2 = await manager.acquire_for_run(sessions, claimed1, settings)
        assert len(backend.created) == 2
        assert backend.created[0].destroyed is True
        assert backend.created[1].write_skill_calls == 0
        assert [m.content_hash for m in backend.created[1].skill_mounts] == ["2" * 64]
        assert await handle2.instance.read_file("report.txt") == b"keep-me"
    finally:
        sessions_mod._SANDBOX_SKILL_MOUNT_LOADER = prev_loader
        await manager.aclose()
        await engine.dispose()
