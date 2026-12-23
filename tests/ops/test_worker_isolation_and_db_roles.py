"""Stage 5F：多 Worker 实例隔离运行目录、liveness/readiness/draining 探针、命名空间清理与 DB 角色权限探针验证。"""

from __future__ import annotations

import asyncio
import importlib.util
import os
from pathlib import Path
import sys
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
import yaml

from app.core.config import get_config
from app.core.settings import AppSettings, WorkerSettings
from app.db.session import probe_pg_service_role
from app.models.run import DistributedLease, RunWorkerHeartbeat
from app.services.worker.maintenance import try_acquire_or_renew_lease
from app.services.worker.scheduler import WorkerRuntime, read_worker_health_marker
from tests.support.postgres import isolated_postgres_db

ROOT = Path(__file__).resolve().parents[2]


def _load_preflight_module() -> Any:
    spec = importlib.util.spec_from_file_location("loom_docker_preflight", ROOT / "docker" / "preflight.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


async def _run_healthcheck(pg_env: dict[str, str], *, runtime_dir: Path, instance_id: str, mode: str = "liveness") -> int:
    env = os.environ.copy()
    env.update(
        {
            **pg_env,
            "WORKER_RUNTIME_DIR": str(runtime_dir),
            "WORKER_INSTANCE_ID": instance_id,
            "WORKER_HEALTH_FILE": "",
        }
    )
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(ROOT / "docker" / "healthcheck.py"),
        "worker",
        "--mode",
        mode,
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await asyncio.wait_for(proc.communicate(), timeout=15.0)
    return int(proc.returncode or 0)


def test_compose_isolates_per_container_tmpfs_and_preserves_shared_asset_volumes() -> None:
    """校验 docker-compose.yml：api/worker 使用每容器独立 tmpfs 隔离 /tmp，保留只读共享 skill-cache 并移除已废弃 workspace-volumes。"""
    compose = yaml.safe_load((ROOT / "docker" / "docker-compose.yml").read_text(encoding="utf-8"))
    volumes = compose.get("volumes") or {}
    assert "api-tmp" not in volumes
    assert "worker-tmp" not in volumes
    assert "skill-cache" in volumes
    assert "workspace-volumes" not in volumes

    for svc_name in ("api", "worker"):
        svc = compose["services"][svc_name]
        tmpfs = svc.get("tmpfs") or []
        assert any(str(entry).startswith("/tmp:") and "mode=1777" in str(entry) for entry in tmpfs), f"{svc_name} 缺少非 root 可写 tmpfs"
        svc_vols = [str(v) for v in (svc.get("volumes") or [])]
        assert not any(v.endswith(":/tmp") for v in svc_vols), f"{svc_name} 不应挂载共享命名卷到 /tmp"
        assert any("/var/cache/loom-sandbox" in v for v in svc_vols)
        assert not any("/var/lib/loom-workspaces" in v for v in svc_vols)

    worker_env = compose["services"]["worker"].get("environment") or {}
    assert worker_env.get("WORKER_RUNTIME_DIR") == "/tmp/loom-worker-runtime"
    assert "WORKER_HEALTH_FILE" not in worker_env


@pytest.mark.anyio
async def test_two_concurrent_workers_isolation_drain_terminate_restart_and_scoped_cleanup(tmp_path: Path) -> None:
    """双 Worker 并发运行在同一基础目录下：排空/终止/重启/清理 A 绝不影响 B 的健康、临时目录与租约（真实 PG16）。"""
    shared_runtime_root = tmp_path / "runtime-root"
    async with isolated_postgres_db("dual_workers") as (engine, sessions, _db_name):
        pg_url = make_url(engine.url.render_as_string(hide_password=False))
        db_path = {
            "POSTGRESQL_HOSTNAME": pg_url.host or "127.0.0.1",
            "POSTGRESQL_PORT": str(pg_url.port or 5432),
            "POSTGRESQL_USERNAME": pg_url.username or "postgres",
            "POSTGRESQL_PASSWORD": pg_url.password or "",
            "POSTGRESQL_DATABASE": pg_url.database or "postgres",
        }

        async def _noop_resolver(_db: Any, _run: Any) -> Any:
            return ()

        settings_a = AppSettings(
            worker=WorkerSettings(
                heartbeat_seconds=0.1,
                stale_seconds=30,
                drain_seconds=2,
                runtime_dir=str(shared_runtime_root),
                instance_id="worker-a",
            )
        )
        settings_b = AppSettings(
            worker=WorkerSettings(
                heartbeat_seconds=0.1,
                stale_seconds=30,
                drain_seconds=2,
                runtime_dir=str(shared_runtime_root),
                instance_id="worker-b",
            )
        )

        rt_a = WorkerRuntime(
            sessions,
            settings=settings_a,
            resolve_tools=_noop_resolver,
            idle_seconds=0.05,
            worker_id="worker-a",
            control_sessionmaker_factory=lambda: None,
        )
        rt_b = WorkerRuntime(
            sessions,
            settings=settings_b,
            resolve_tools=_noop_resolver,
            idle_seconds=0.05,
            worker_id="worker-b",
            control_sessionmaker_factory=lambda: None,
        )

        # 为 B 预置租约，验证 A 停止或重启绝不触碰 B 的租约
        assert await try_acquire_or_renew_lease(sessions, "lease:b-owned", "worker-b", ttl_seconds=60) is True
        assert await try_acquire_or_renew_lease(sessions, "lease:a-owned", "worker-a", ttl_seconds=60) is True

        task_a = asyncio.create_task(rt_a.run())
        task_b = asyncio.create_task(rt_b.run())

        try:
            # 等待两个 Worker 的隔离健康文件与就绪标记落盘
            for _ in range(50):
                if (
                    rt_a.runtime_paths.health_file
                    and rt_a.runtime_paths.health_file.is_file()
                    and rt_b.runtime_paths.health_file
                    and rt_b.runtime_paths.health_file.is_file()
                ):
                    break
                await asyncio.sleep(0.05)

            assert rt_a.runtime_paths.health_file is not None and rt_a.runtime_paths.health_file.is_file()
            assert rt_b.runtime_paths.health_file is not None and rt_b.runtime_paths.health_file.is_file()
            assert rt_a.runtime_paths.health_file != rt_b.runtime_paths.health_file
            assert rt_a.runtime_paths.tmp_dir is not None and rt_b.runtime_paths.tmp_dir is not None

            # 在双方各自专属 tmp 目录创建临时文件
            file_a = rt_a.runtime_paths.tmp_dir / "loom-temp-a.txt"
            file_b = rt_b.runtime_paths.tmp_dir / "loom-temp-b.txt"
            file_a.write_text("a-data", encoding="utf-8")
            file_b.write_text("b-data", encoding="utf-8")

            # 1) 双方 liveness & readiness 均通过
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-a", mode="liveness") == 0
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-a", mode="readiness") == 0
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-b", mode="liveness") == 0
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-b", mode="readiness") == 0

            # 2) preflight 清理严格限定在 worker-a 的命名空间，worker-b 临时文件完好无损
            preflight = _load_preflight_module()
            preflight._cleanup_stale_tmp_files(runtime_dir=shared_runtime_root, instance_id="worker-a")
            assert not file_a.exists()
            assert file_b.is_file() and file_b.read_text(encoding="utf-8") == "b-data"

            # 3) 模拟 A 触发 4D 停止认领（request_drain）：立即撤销 A 的 readiness，同时保留 A 的 liveness；B 完全不受影响
            rt_a.request_drain()
            marker_a_draining = read_worker_health_marker(rt_a.runtime_paths.health_file)
            assert marker_a_draining is not None and marker_a_draining["state"] == "draining"
            assert rt_a.runtime_paths.readiness_file is not None and not rt_a.runtime_paths.readiness_file.exists()
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-a", mode="readiness") == 1
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-b", mode="readiness") == 0

            # 4) 等待 A 完成优雅停机：仅删除 A 自身标记和目录，B 的健康文件、临时文件、心跳与租约完全不受影响
            await asyncio.wait_for(task_a, timeout=5.0)
            assert not rt_a.runtime_paths.health_file.exists()
            assert rt_b.runtime_paths.health_file.is_file()
            assert file_b.is_file()
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-a", mode="liveness") == 1
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-b", mode="liveness") == 0
            assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-b", mode="readiness") == 0

            async with sessions() as db:
                hb_a = await db.get(RunWorkerHeartbeat, "worker-a")
                hb_b = await db.get(RunWorkerHeartbeat, "worker-b")
                lease_b = await db.get(DistributedLease, "lease:b-owned")
                assert hb_a is not None and hb_a.stopped_at is not None
                assert hb_b is not None and hb_b.stopped_at is None
                assert lease_b is not None and lease_b.holder_id == "worker-b"

            # 5) 重启 A：恢复健康与就绪，B 持续无感运行
            rt_a2 = WorkerRuntime(
                sessions,
                settings=settings_a,
                resolve_tools=_noop_resolver,
                idle_seconds=0.05,
                worker_id="worker-a",
                control_sessionmaker_factory=lambda: None,
            )
            task_a2 = asyncio.create_task(rt_a2.run())
            try:
                for _ in range(50):
                    if rt_a2.runtime_paths.health_file and rt_a2.runtime_paths.health_file.is_file():
                        break
                    await asyncio.sleep(0.05)
                assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-a", mode="readiness") == 0
                assert await _run_healthcheck(db_path, runtime_dir=shared_runtime_root, instance_id="worker-b", mode="readiness") == 0
                assert file_b.is_file()
            finally:
                rt_a2.request_drain()
                await asyncio.wait_for(task_a2, timeout=5.0)
        finally:
            rt_b.request_drain()
            if not task_a.done():
                rt_a.request_drain()
                await asyncio.wait_for(task_a, timeout=5.0)
            await asyncio.wait_for(task_b, timeout=5.0)


@pytest.mark.anyio
async def test_db_role_probe_detects_wrong_roles_for_migrate_api_and_worker() -> None:
    """单元测试三角色权限探针：拒绝运行态 SUPERUSER/BYPASSRLS/DDL 角色，也拒绝无 DDL 权限的迁移角色。"""

    class _FakeResult:
        def __init__(self, *, mapping_row: dict[str, Any] | None = None, scalar_val: Any = None) -> None:
            self._mapping_row = mapping_row
            self._scalar_val = scalar_val

        def mappings(self) -> "_FakeResult":
            return self

        def first(self) -> dict[str, Any] | None:
            return self._mapping_row

        def scalar(self) -> Any:
            return self._scalar_val

    class _FakeConn:
        def __init__(self, role: dict[str, Any], *, table_exists: bool = True, has_dml: bool = True) -> None:
            self._role = role
            self._table_exists = table_exists
            self._has_dml = has_dml

        async def execute(self, stmt: Any, params: Any = None) -> _FakeResult:
            del params
            sql = str(stmt)
            if "FROM pg_roles" in sql:
                return _FakeResult(mapping_row=self._role)
            if "to_regclass" in sql:
                return _FakeResult(scalar_val=self._table_exists)
            return _FakeResult(scalar_val=self._has_dml)

    # 1. 合法运行态角色（非超管、无 BYPASSRLS、无 DDL、有 DML）
    good_rt = {"role_name": "loom_runtime", "is_superuser": False, "bypass_rls": False, "can_create_ddl": False}
    assert (await probe_pg_service_role(_FakeConn(good_rt), service_role="api")).ok is True
    assert (await probe_pg_service_role(_FakeConn(good_rt), service_role="worker")).ok is True
    # 若错将运行态角色用于 migrate -> 检测到缺少 DDL 权限！
    bad_mig = await probe_pg_service_role(_FakeConn(good_rt), service_role="migrate")
    assert bad_mig.ok is False and any("CREATE/DDL" in v for v in bad_mig.violations)

    # 2. 合法迁移角色（有 DDL）用于 migrate 通过，但错用于 api / worker 必须被拦截！
    mig_role = {"role_name": "loom_migrator", "is_superuser": False, "bypass_rls": False, "can_create_ddl": True}
    assert (await probe_pg_service_role(_FakeConn(mig_role), service_role="migrate")).ok is True
    bad_api = await probe_pg_service_role(_FakeConn(mig_role), service_role="api")
    assert bad_api.ok is False and any("DDL CREATE" in v for v in bad_api.violations)

    # 3. 超级管理员 / BYPASSRLS 错用于 worker -> 必须被拦截！
    super_role = {"role_name": "postgres", "is_superuser": True, "bypass_rls": True, "can_create_ddl": True}
    bad_worker = await probe_pg_service_role(_FakeConn(super_role), service_role="worker")
    assert bad_worker.ok is False
    assert any("SUPERUSER" in v for v in bad_worker.violations)
    assert any("BYPASSRLS" in v for v in bad_worker.violations)


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_real_role_probe_distinguishes_migrate_vs_api_vs_worker() -> None:
    """在临时 PG 16 库上创建真实 migrate 角色与 runtime 角色，验证角色权限探针端到端准确识别正误角色。"""
    cfg_url = make_url(get_config().database_url)
    if not cfg_url.drivername.startswith("postgresql"):
        pytest.skip("当前环境未配置 PostgreSQL 连接")
    pg_host = os.getenv("PG_TEST_HOST", cfg_url.host or "127.0.0.1")
    pg_port = int(os.getenv("PG_TEST_PORT", str(cfg_url.port or 5432)))
    pg_user = os.getenv("PG_TEST_USER", cfg_url.username or "postgres")
    pg_pass = os.getenv("PG_TEST_PASSWORD", cfg_url.password or "")

    suffix = uuid4().hex[:10]
    db_name = f"loom_stage5f_{suffix}"
    mig_role = f"loom_s5f_mig_{suffix}"
    rt_role = f"loom_s5f_rt_{suffix}"
    pwd = f"S5f_{suffix}_Pass!"

    admin = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_user, password=pg_pass, database="postgres")
    try:
        await admin.execute(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'")
        await admin.execute(f"CREATE ROLE \"{mig_role}\" LOGIN PASSWORD '{pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
        await admin.execute(f"CREATE ROLE \"{rt_role}\" LOGIN PASSWORD '{pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
    finally:
        await admin.close()

    try:
        db_admin = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_user, password=pg_pass, database=db_name)
        try:
            await db_admin.execute("CREATE EXTENSION IF NOT EXISTS vector")
            await db_admin.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
            await db_admin.execute(f'GRANT USAGE, CREATE ON SCHEMA public TO "{mig_role}"')
            await db_admin.execute(f'GRANT USAGE ON SCHEMA public TO "{rt_role}"')
            await db_admin.execute("CREATE TABLE loom_agent_run (id TEXT PRIMARY KEY)")
            await db_admin.execute(f'GRANT SELECT, INSERT, UPDATE ON loom_agent_run TO "{rt_role}"')
        finally:
            await db_admin.close()

        mig_eng = create_async_engine(f"postgresql+asyncpg://{mig_role}:{pwd}@{pg_host}:{pg_port}/{db_name}")
        rt_eng = create_async_engine(f"postgresql+asyncpg://{rt_role}:{pwd}@{pg_host}:{pg_port}/{db_name}")
        try:
            async with mig_eng.connect() as conn:
                assert (await probe_pg_service_role(conn, service_role="migrate")).ok is True
                assert (await probe_pg_service_role(conn, service_role="worker")).ok is False
            async with rt_eng.connect() as conn:
                assert (await probe_pg_service_role(conn, service_role="api")).ok is True
                assert (await probe_pg_service_role(conn, service_role="worker")).ok is True
                assert (await probe_pg_service_role(conn, service_role="migrate")).ok is False
        finally:
            await mig_eng.dispose()
            await rt_eng.dispose()
    finally:
        cleanup = await asyncpg.connect(host=pg_host, port=pg_port, user=pg_user, password=pg_pass, database="postgres")
        try:
            await cleanup.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                db_name,
            )
            await cleanup.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
            await cleanup.execute(f'DROP ROLE IF EXISTS "{mig_role}"')
            await cleanup.execute(f'DROP ROLE IF EXISTS "{rt_role}"')
        finally:
            await cleanup.close()
