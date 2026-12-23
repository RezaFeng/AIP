# -*- coding: utf-8 -*-
"""Loom 单一基线 001_initial.py 双租户备份恢复演练、PostgreSQL 16 扩展索引漂移拦截与三角色 RLS 隔离实测。"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
import sqlalchemy as sa
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db import session as _db_session_hooks  # noqa: F401 - 确保注册全局租户与 PG RLS 监听钩子
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.skill import Skill
from app.models.space import CollabSpace
from migrations.helpers import verified_pg_extension_indexes
from tests.support.migrations import (
    run_alembic_cmd,
    run_alembic_raw,
    sqlite_alembic_env,
    sqlite_backup_file,
)

pytestmark = pytest.mark.slow

_RLS_VERIFIED_TABLES: tuple[str, ...] = (
    "loom_collab_space",
    "loom_collab_space_agent",
    "loom_memory_item",
    "loom_agent_run",
    "loom_run_step_snapshot",
    "loom_run_tool_action",
)


async def _seed_baseline_samples(conn: AsyncConnection) -> None:
    """在 001 基线写入双租户运行与平台共享技能样本。"""
    now = shanghai_now(naive=True)
    await conn.execute(
        text(
            "INSERT INTO loom_agent_run "
            "(id, tenant_id, owner_id, thread_id, state, input_text, model_id, version, create_time, update_time, is_deleted) "
            "VALUES "
            "('run-t1', 1, 1, 'th-t1', 'queued', 't1 task', 1, 1, :now, :now, 0), "
            "('run-t2', 2, 2, 'th-t2', 'queued', 't2 task', 1, 1, :now, :now, 0)"
        ),
        {"now": now},
    )
    await conn.execute(
        text(
            "INSERT INTO loom_collab_space "
            "(id, tenant_id, owner_id, title, version, create_time, update_time, is_deleted) "
            "VALUES ('sp-t1', 1, 1, 'Space T1', 1, :now, :now, 0)"
        ),
        {"now": now},
    )
    await conn.execute(
        text(
            "INSERT INTO loom_skill "
            "(id, tenant_id, owner_id, name, description, current_version, published_version, enabled, version, create_time, update_time, is_deleted) "
            "VALUES "
            "(21, 2, 2, 'sk-t2', 'tenant 2 private skill', 1, 1, true, 1, :now, :now, 0), "
            "(99, NULL, 1, 'sk-platform', 'platform shared skill', 1, 1, true, 1, :now, :now, 0)"
        ),
        {"now": now},
    )


async def _snapshot_baseline(conn: AsyncConnection) -> dict[str, Any]:
    rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
    runs = [tuple(r) for r in (await conn.execute(text("SELECT id, tenant_id, owner_id, state FROM loom_agent_run ORDER BY id"))).fetchall()]
    spaces = [tuple(r) for r in (await conn.execute(text("SELECT id, tenant_id, title FROM loom_collab_space ORDER BY id"))).fetchall()]
    skills = [tuple(r) for r in (await conn.execute(text("SELECT id, tenant_id, name FROM loom_skill ORDER BY id"))).fetchall()]
    return {"rev": str(rev), "runs": runs, "spaces": spaces, "skills": skills}


@pytest.mark.anyio
async def test_sqlite_baseline_backup_restore_and_roundtrip(tmp_path: Path) -> None:
    """SQLite：验证 001 基线升级、在线备份恢复一致性与降级重建零漂移。"""
    src_db = tmp_path / "loom_src.db"
    bak_db = tmp_path / "loom_bak.db"
    src_env = sqlite_alembic_env(src_db)

    await asyncio.to_thread(run_alembic_cmd, src_env, "upgrade", "head")
    await asyncio.to_thread(run_alembic_cmd, src_env, "check")

    src_engine = create_async_engine(f"sqlite+aiosqlite:///{src_db}")
    try:
        async with src_engine.begin() as conn:
            await _seed_baseline_samples(conn)
            before = await _snapshot_baseline(conn)
    finally:
        await src_engine.dispose()

    sqlite_backup_file(src_db, bak_db)
    bak_engine = create_async_engine(f"sqlite+aiosqlite:///{bak_db}")
    try:
        async with bak_engine.begin() as conn:
            after = await _snapshot_baseline(conn)
    finally:
        await bak_engine.dispose()
    assert after == before

    await asyncio.to_thread(run_alembic_cmd, src_env, "downgrade", "base")
    await asyncio.to_thread(run_alembic_cmd, src_env, "upgrade", "head")
    await asyncio.to_thread(run_alembic_cmd, src_env, "check")


@pytest.mark.anyio
async def test_pg_baseline_migrations_index_drift_and_rls_runtime_role() -> None:
    """隔离 PostgreSQL 16：三角色矩阵、备份恢复演练、扩展索引漂移拦截与运行时 RLS 最小权限验证。"""
    url = make_url(get_config().database_url)
    if not url.drivername.startswith("postgresql"):
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG 实测")

    pg_host = url.host or "127.0.0.1"
    pg_port = int(url.port or 5432)
    pg_admin_user = url.username or "postgres"
    pg_admin_pwd = url.password or ""

    try:
        admin_conn = await asyncpg.connect(
            host=pg_host,
            port=pg_port,
            user=pg_admin_user,
            password=pg_admin_pwd,
            database="postgres",
            timeout=3.0,
        )
    except Exception as exc:
        pytest.skip(f"PostgreSQL 实例不可达 ({pg_host}:{pg_port}): {exc}")

    suffix = uuid4().hex[:10]
    temp_db = f"loom_mig_{suffix}"
    backup_db = f"loom_bak_{suffix}"
    migration_role = f"loom_mig_role_{suffix}"
    migration_pwd = f"Mig_{suffix}_Pass!"
    runtime_role = f"loom_rt_role_{suffix}"
    runtime_pwd = f"Rt_{suffix}_Pass!"

    try:
        await admin_conn.execute(f"CREATE ROLE \"{migration_role}\" LOGIN PASSWORD '{migration_pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
        await admin_conn.execute(f"CREATE ROLE \"{runtime_role}\" LOGIN PASSWORD '{runtime_pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
        await admin_conn.execute(f'CREATE DATABASE "{temp_db}" OWNER "{migration_role}"')

        ext_conn = await asyncpg.connect(
            host=pg_host,
            port=pg_port,
            user=pg_admin_user,
            password=pg_admin_pwd,
            database=temp_db,
        )
        try:
            await ext_conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
            await ext_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            await ext_conn.execute(f'GRANT ALL ON SCHEMA public TO "{migration_role}"')
        finally:
            await ext_conn.close()

        pg_alembic_env = {
            **os.environ,
            "POSTGRESQL_HOSTNAME": pg_host,
            "POSTGRESQL_PORT": str(pg_port),
            "POSTGRESQL_USERNAME": migration_role,
            "POSTGRES_USER": migration_role,
            "POSTGRESQL_PASSWORD": migration_pwd,
            "POSTGRES_PASSWORD": migration_pwd,
            "POSTGRESQL_DATABASE": temp_db,
            "POSTGRES_DB": temp_db,
        }

        await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "upgrade", "head")
        await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")

        owner_engine = create_async_engine(
            sa.URL.create(
                "postgresql+asyncpg",
                username=migration_role,
                password=migration_pwd,
                host=pg_host,
                port=pg_port,
                database=temp_db,
            ),
            pool_pre_ping=True,
        )
        try:
            # 1) 写入双租户样本并通过 TEMPLATE 数据库克隆模拟备份恢复校验
            async with owner_engine.begin() as conn:
                await conn.execute(text("SELECT set_config('app.bypass_rls', 'on', true)"))
                await _seed_baseline_samples(conn)
                pre_pg_snapshot = await _snapshot_baseline(conn)
                for tbl in _RLS_VERIFIED_TABLES:
                    row = (
                        await conn.execute(
                            text(
                                "SELECT c.relrowsecurity, c.relforcerowsecurity "
                                "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                                "WHERE n.nspname = current_schema() AND c.relname = :t"
                            ),
                            {"t": tbl},
                        )
                    ).fetchone()
                    assert row == (True, True), f"{tbl} 未启用 ENABLE/FORCE RLS: {row!r}"

            await owner_engine.dispose()
            await admin_conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                temp_db,
            )
            await admin_conn.execute(f'CREATE DATABASE "{backup_db}" TEMPLATE "{temp_db}" OWNER "{migration_role}"')
            bak_engine = create_async_engine(
                sa.URL.create(
                    "postgresql+asyncpg",
                    username=migration_role,
                    password=migration_pwd,
                    host=pg_host,
                    port=pg_port,
                    database=backup_db,
                ),
                pool_pre_ping=True,
            )
            try:
                async with bak_engine.begin() as bak_conn:
                    await bak_conn.execute(text("SELECT set_config('app.bypass_rls', 'on', true)"))
                    assert await _snapshot_baseline(bak_conn) == pre_pg_snapshot
            finally:
                await bak_engine.dispose()

            # 2) 负向漂移检测 A：未知索引
            async with owner_engine.begin() as conn:
                await conn.execute(text("CREATE INDEX ix_tmp_unknown_drift_probe ON loom_collab_space (title)"))
            try:
                drift_res = await asyncio.to_thread(run_alembic_raw, pg_alembic_env, "check")
                assert drift_res.returncode != 0, "未知索引漂移未被 alembic check 拦截"
                assert "ix_tmp_unknown_drift_probe" in (drift_res.stdout + "\n" + drift_res.stderr)
            finally:
                async with owner_engine.begin() as conn:
                    await conn.execute(text("DROP INDEX IF EXISTS ix_tmp_unknown_drift_probe"))
            await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")

            # 3) 负向漂移检测 B/C：缺失扩展索引与同名错误 B-tree 索引
            try:
                async with owner_engine.begin() as conn:
                    await conn.execute(text("DROP INDEX ix_loom_memory_item_hnsw_768"))
                    assert ("loom_memory_item", "ix_loom_memory_item_hnsw_768") not in await conn.run_sync(verified_pg_extension_indexes)
                drop_res = await asyncio.to_thread(run_alembic_raw, pg_alembic_env, "check")
                assert drop_res.returncode != 0
                assert "ix_loom_memory_item_hnsw_768" in (drop_res.stdout + "\n" + drop_res.stderr)

                async with owner_engine.begin() as conn:
                    await conn.execute(text("CREATE INDEX ix_loom_memory_item_hnsw_768 ON loom_memory_item (id)"))
                    assert ("loom_memory_item", "ix_loom_memory_item_hnsw_768") not in await conn.run_sync(verified_pg_extension_indexes)
                tamper_res = await asyncio.to_thread(run_alembic_raw, pg_alembic_env, "check")
                assert tamper_res.returncode != 0
                assert "ix_loom_memory_item_hnsw_768" in (tamper_res.stdout + "\n" + tamper_res.stderr)
            finally:
                async with owner_engine.begin() as conn:
                    await conn.execute(text("DROP INDEX IF EXISTS ix_loom_memory_item_hnsw_768"))
                    await conn.execute(
                        text(
                            "CREATE INDEX ix_loom_memory_item_hnsw_768 "
                            "ON loom_memory_item "
                            "USING hnsw ((embedding::vector(768)) vector_cosine_ops) "
                            "WHERE state = 'active' AND is_deleted = 0 AND vector_dims(embedding) = 768"
                        )
                    )
            await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")

            # 4) 授予非特权运行角色最小 DML 权限
            async with owner_engine.begin() as conn:
                await conn.execute(text(f'GRANT USAGE ON SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO "{runtime_role}"'))
        finally:
            await owner_engine.dispose()

        # 5) 使用非特权运行角色验证 strict 与 dual RLS 隔离
        rt_engine = create_async_engine(
            sa.URL.create(
                "postgresql+asyncpg",
                username=runtime_role,
                password=runtime_pwd,
                host=pg_host,
                port=pg_port,
                database=temp_db,
            ),
            pool_pre_ping=True,
        )
        rt_sessions = async_sessionmaker(rt_engine, expire_on_commit=False)
        try:
            with tenant_scope(1):
                async with rt_sessions.begin() as db:
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t1"]
                    assert [r[0] for r in (await db.execute(text("SELECT id FROM loom_agent_run ORDER BY id"))).fetchall()] == ["run-t1"]
                    assert (await db.execute(text("UPDATE loom_agent_run SET state = 'cancelled' WHERE id = 'run-t2'"))).rowcount == 0
                    db.add_all(
                        [
                            CollabSpace(id="sp-t1-b1", tenant_id=1, owner_id=1, title="Bulk 1"),
                            CollabSpace(id="sp-t1-b2", tenant_id=1, owner_id=1, title="Bulk 2"),
                        ]
                    )

            with tenant_scope(2):
                async with rt_sessions.begin() as db:
                    assert sorted((await db.scalars(select(Skill.id))).all()) == [21, 99]
                    assert (await db.execute(text("UPDATE loom_skill SET description = 'hijacked' WHERE id = 99"))).rowcount == 0
                    assert (await db.execute(text("DELETE FROM loom_skill WHERE id = 99"))).rowcount == 0

            async with rt_sessions.begin() as db:
                with tenant_scope(1):
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t1"]
                with tenant_scope(2):
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t2"]
                with system_cross_tenant_scope("rls_maint_check"):
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t1", "run-t2"]
        finally:
            await rt_engine.dispose()
    finally:
        for db_name in (backup_db, temp_db):
            await admin_conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                db_name,
            )
            await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{runtime_role}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{migration_role}"')
        await admin_conn.close()
