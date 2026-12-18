# -*- coding: utf-8 -*-
"""阶段 0C：双租户历史迁移（空库/007/008/010/012 → head 与独立事务分段升级）及 PostgreSQL 非特权运行角色 RLS 验证。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import os
from pathlib import Path
import subprocess
import sys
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
from tests.support.migrations import (
    REPO_ROOT,
    assert_backfill_for_seed,
    exercise_direct_upgrade_to_head,
    run_alembic_cmd,
    seed_multitenant_at_revision,
)

pytestmark = pytest.mark.slow

_START_REVISIONS: tuple[str, ...] = ("empty", "007", "008", "010", "012")


async def _run_step_by_step_transactions(
    alembic_env: dict[str, str],
    run_tx: Callable[[Callable[[AsyncConnection], Awaitable[Any]]], Awaitable[Any]],
    *,
    is_pg: bool,
) -> None:
    """在独立事务中逐版本执行 007→008→009→010→011→012 并验证 012→011→012 无损降级往返。"""
    now = shanghai_now(naive=True)

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "007")
    await run_tx(lambda c: seed_multitenant_at_revision(c, "007", is_pg=is_pg))

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "008")
    await run_tx(lambda c: assert_backfill_for_seed(c, "007", is_pg=is_pg))
    await run_tx(lambda c: seed_multitenant_at_revision(c, "008", is_pg=is_pg))

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "009")
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "010")
    await run_tx(lambda c: assert_backfill_for_seed(c, "008", is_pg=is_pg))
    await run_tx(lambda c: seed_multitenant_at_revision(c, "010", is_pg=is_pg))

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "011")
    await run_tx(lambda c: assert_backfill_for_seed(c, "010", is_pg=is_pg))

    async def _seed_011_extras(conn: AsyncConnection) -> None:
        await conn.execute(
            text(
                "INSERT INTO yp_agent_skill (id, tenant_id, agent_id, skill_id, skill_version, create_time, update_time, status, is_deleted) "
                "VALUES (3, 1, 101, 12, 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        if is_pg:
            await conn.execute(
                text(
                    "INSERT INTO yp_skill "
                    "(id, tenant_id, owner_id, name, description, enabled, current_version, published_version, create_time, update_time, status, is_deleted) "
                    "VALUES (99, NULL, 1, 'sk-platform', 'platform shared', TRUE, 1, 1, :now, :now, 1, 0)"
                ),
                {"now": now},
            )
            await conn.execute(text("SELECT setval(pg_get_serial_sequence('yp_skill', 'id'), (SELECT MAX(id) FROM yp_skill))"))
        await seed_multitenant_at_revision(conn, "011", is_pg=is_pg)

    await run_tx(_seed_011_extras)

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
    if not is_pg:
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
    await run_tx(lambda c: assert_backfill_for_seed(c, "011", is_pg=is_pg))

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "downgrade", "011")
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
    if not is_pg:
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
    await run_tx(lambda c: assert_backfill_for_seed(c, "011", is_pg=is_pg))


@pytest.mark.anyio
async def test_sqlite_multitenant_upgrades_from_each_start_revision(tmp_path: Path) -> None:
    """隔离 SQLite：分别演练空库/007/008/010/012 直达 head 及独立事务分段升级与降级往返。"""
    for start_rev in _START_REVISIONS:
        db_path = tmp_path / f"stage0c-from-{start_rev}.db"
        env = {**os.environ, "DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)}
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")

        async def _run_tx(fn: Callable[[AsyncConnection], Awaitable[Any]], _eng=engine) -> Any:
            async with _eng.begin() as conn:
                return await fn(conn)

        try:
            await exercise_direct_upgrade_to_head(env, _run_tx, start_revision=start_rev, is_pg=False)
        finally:
            await engine.dispose()

    staged_path = tmp_path / "stage0c-staged.db"
    staged_env = {**os.environ, "DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(staged_path)}
    staged_engine = create_async_engine(f"sqlite+aiosqlite:///{staged_path}")

    async def _run_staged_tx(fn: Callable[[AsyncConnection], Awaitable[Any]]) -> Any:
        async with staged_engine.begin() as conn:
            return await fn(conn)

    try:
        await _run_step_by_step_transactions(staged_env, _run_staged_tx, is_pg=False)
    finally:
        await staged_engine.dispose()


@pytest.mark.anyio
async def test_pg_staged_multitenant_migrations_and_rls_runtime_role() -> None:
    """一次性隔离 PostgreSQL 库：演练空库/007/008/010/012→head、分段升级与非特权运行角色 RLS 最小权限矩阵。"""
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
    temp_db = f"yp_stage0_mig_{suffix}"
    runtime_role = f"yp_stage0_rt_{suffix}"
    runtime_pwd = f"Rt_{suffix}_Pass!"

    try:
        owner_row = await admin_conn.fetchrow(
            "SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1",
            pg_admin_user,
        )
        assert owner_row is not None
        print(f"[0C-PG-ROLE] init_owner={owner_row['rolname']} rolsuper={owner_row['rolsuper']} rolbypassrls={owner_row['rolbypassrls']}")

        await admin_conn.execute(f"CREATE DATABASE \"{temp_db}\" TEMPLATE template0 ENCODING 'UTF8'")
        await admin_conn.execute(f"CREATE ROLE \"{runtime_role}\" LOGIN PASSWORD '{runtime_pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
        rt_row = await admin_conn.fetchrow("SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1", runtime_role)
        assert rt_row is not None and rt_row["rolsuper"] is False and rt_row["rolbypassrls"] is False

        pg_alembic_env = {
            **os.environ,
            "DB_BACKEND": "postgresql",
            "POSTGRESQL_HOSTNAME": pg_host,
            "POSTGRESQL_PORT": str(pg_port),
            "POSTGRESQL_USERNAME": pg_admin_user,
            "POSTGRES_USER": pg_admin_user,
            "POSTGRESQL_PASSWORD": pg_admin_pwd,
            "POSTGRES_PASSWORD": pg_admin_pwd,
            "POSTGRESQL_DATABASE": temp_db,
            "POSTGRES_DB": temp_db,
        }
        owner_engine = create_async_engine(
            sa.URL.create(
                "postgresql+asyncpg",
                username=pg_admin_user,
                password=pg_admin_pwd,
                host=pg_host,
                port=pg_port,
                database=temp_db,
            ),
            pool_pre_ping=True,
        )

        async def _owner_tx(fn: Callable[[AsyncConnection], Awaitable[Any]]) -> Any:
            async with owner_engine.begin() as conn:
                await conn.execute(text("SELECT set_config('app.bypass_rls', 'on', true)"))
                return await fn(conn)

        try:
            # 1) 分别独立演练空库、007、008、010、012 直达 head（每轮前 downgrade base 清空隔离起点）
            for start_rev in _START_REVISIONS:
                await exercise_direct_upgrade_to_head(pg_alembic_env, _owner_tx, start_revision=start_rev, is_pg=True)
                if start_rev == "empty":
                    pg_check = await asyncio.to_thread(
                        subprocess.run,
                        [sys.executable, "-m", "alembic", "check"],
                        cwd=REPO_ROOT,
                        env=pg_alembic_env,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    if pg_check.returncode != 0:
                        combined = pg_check.stdout + "\n" + pg_check.stderr
                        for forbidden in ("add_table", "remove_table", "add_column", "remove_column", "modify_nullable", "add_constraint", "remove_constraint"):
                            assert forbidden not in combined, f"PostgreSQL alembic check 发现结构漂移 ({forbidden}):\n{combined}"
                await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "downgrade", "base")

            # 2) 分开执行独立升级事务（007→008→009→010→011→012）+ 012→011→012 降级往返
            await _run_step_by_step_transactions(pg_alembic_env, _owner_tx, is_pg=True)

            # 3) 授予非特权运行角色最小 DML 权限（无 DDL / 无 SUPERUSER / 无 BYPASSRLS）
            async with owner_engine.begin() as conn:
                await conn.execute(text(f'GRANT USAGE ON SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO "{runtime_role}"'))
        finally:
            await owner_engine.dispose()

        # 4) 使用非特权运行角色实测 ORM、批量写、原生 SQL RLS 硬拦截、事务内切换作用域及受控跨租户维护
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
                    assert [r[0] for r in (await db.execute(text("SELECT id FROM yp_agent_run ORDER BY id"))).fetchall()] == ["run-t1"]
                    res_upd = await db.execute(text("UPDATE yp_agent_run SET state = 'cancelled' WHERE id = 'run-t2'"))
                    assert res_upd.rowcount == 0
                    db.add_all(
                        [
                            CollabSpace(id="sp-t1-b1", tenant_id=1, owner_id=1, title="Bulk 1"),
                            CollabSpace(id="sp-t1-b2", tenant_id=1, owner_id=1, title="Bulk 2"),
                        ]
                    )

            with tenant_scope(2):
                async with rt_sessions.begin() as db:
                    assert sorted((await db.scalars(select(Skill.id))).all()) == [21, 99]
                    assert (await db.execute(text("UPDATE yp_skill SET description = 'hijacked' WHERE id = 99"))).rowcount == 0
                    assert (await db.execute(text("DELETE FROM yp_skill WHERE id = 99"))).rowcount == 0

            async with rt_sessions.begin() as db:
                with tenant_scope(1):
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t1"]
                with tenant_scope(2):
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t2"]
                with system_cross_tenant_scope("stage0c_maint"):
                    assert list((await db.scalars(select(AgentRun.id).order_by(AgentRun.id))).all()) == ["run-t1", "run-t2"]
        finally:
            await rt_engine.dispose()
    finally:
        await admin_conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            temp_db,
        )
        await admin_conn.execute(f'DROP DATABASE IF EXISTS "{temp_db}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{runtime_role}"')
        await admin_conn.close()
