# -*- coding: utf-8 -*-
"""阶段 0C：双租户历史迁移（空库/007/008/010/012/013 → head、分段升级、备份恢复）及 PG 三角色 RLS 与索引目录验证。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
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
    SUPPORTED_START_REVISIONS,
    assert_backfill_for_seed,
    exercise_direct_upgrade_to_head,
    run_alembic_cmd,
    run_alembic_raw,
    seed_multitenant_at_revision,
    snapshot_013_business_state,
    sqlite_alembic_env,
    sqlite_backup_file,
)

pytestmark = pytest.mark.slow

_RLS_VERIFIED_TABLES: tuple[str, ...] = (
    "yp_collab_space",
    "yp_collab_space_agent",
    "yp_memory_projection",
    "yp_agent_run",
    "yp_run_step_snapshot",
    "yp_run_tool_action",
)


async def _assert_staged_all_samples(conn: AsyncConnection, *, is_pg: bool) -> None:
    """复核分段升级及降级往返后 007/008/010/011 全部历史样本、显式技能绑定与平台共享技能均无损。"""
    for rev in ("007", "008", "010", "011"):
        await assert_backfill_for_seed(conn, rev, is_pg=is_pg)

    explicit_binding = (await conn.execute(text("SELECT id, tenant_id, agent_id, skill_id, skill_version FROM yp_agent_skill WHERE id = 3"))).fetchone()
    assert explicit_binding == (3, 1, 101, 12, 1), f"显式锁定技能绑定在降级往返后受损: {explicit_binding!r}"

    if is_pg:
        platform_skill = (await conn.execute(text("SELECT id, tenant_id, name, published_version FROM yp_skill WHERE id = 99"))).fetchone()
        assert platform_skill == (99, None, "sk-platform", 1), f"平台级共享技能受损: {platform_skill!r}"


async def _run_step_by_step_transactions(
    alembic_env: dict[str, str],
    run_tx: Callable[[Callable[[AsyncConnection], Awaitable[Any]]], Awaitable[Any]],
    *,
    is_pg: bool,
    expected_pg_owner: str | None = None,
) -> None:
    """在独立 Alembic 进程与独立事务中逐版本执行 007→008→009→010→011→head 并验证 head→011→head 无损降级往返。"""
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
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
    await run_tx(lambda c: _assert_staged_all_samples(c, is_pg=is_pg))

    if is_pg and expected_pg_owner is not None:

        async def _verify_pg_table_ownership_and_force_rls(conn: AsyncConnection) -> None:
            rows = (
                await conn.execute(
                    text(
                        "SELECT c.relname, pg_get_userbyid(c.relowner), c.relrowsecurity, c.relforcerowsecurity "
                        "FROM pg_class c "
                        "JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = 'public' AND c.relname = ANY(:tables) "
                        "ORDER BY c.relname"
                    ),
                    {"tables": list(_RLS_VERIFIED_TABLES)},
                )
            ).fetchall()
            assert len(rows) == len(_RLS_VERIFIED_TABLES)
            for relname, owner, rls_enabled, force_rls in rows:
                assert owner == expected_pg_owner, f"{relname} 表主应为非超管迁移角色 {expected_pg_owner}，实际为 {owner}"
                assert rls_enabled is True and force_rls is True, f"{relname} 未开启 FORCE ROW LEVEL SECURITY"

        await run_tx(_verify_pg_table_ownership_and_force_rls)

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "downgrade", "011")
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
    await run_tx(lambda c: _assert_staged_all_samples(c, is_pg=is_pg))


@pytest.mark.anyio
async def test_sqlite_multitenant_upgrades_from_each_start_revision(tmp_path: Path) -> None:
    """隔离 SQLite：演练空库/007/008/010/012/013 直达 head、独立事务分段升级与 013→014 隔离库备份恢复演练。"""
    for start_rev in SUPPORTED_START_REVISIONS:
        db_path = tmp_path / f"stage0c-from-{start_rev}.db"
        env = sqlite_alembic_env(db_path)
        engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")

        async def _run_tx(fn: Callable[[AsyncConnection], Awaitable[Any]], _eng=engine) -> Any:
            async with _eng.begin() as conn:
                return await fn(conn)

        try:
            await exercise_direct_upgrade_to_head(env, _run_tx, start_revision=start_rev, is_pg=False)
        finally:
            await engine.dispose()

    # 独立演练 013 升级前备份 -> 升至 014 校验向量补齐与配置保留 -> 从备份恢复至新隔离库比对原始业务状态
    drill_primary = tmp_path / "stage0c-013-primary.db"
    drill_backup = tmp_path / "stage0c-013-backup.db"
    drill_restored = tmp_path / "stage0c-013-restored.db"
    drill_env = sqlite_alembic_env(drill_primary)
    await asyncio.to_thread(run_alembic_cmd, drill_env, "upgrade", "013")
    primary_eng = create_async_engine(f"sqlite+aiosqlite:///{drill_primary}")
    try:
        async with primary_eng.begin() as conn:
            await seed_multitenant_at_revision(conn, "013", is_pg=False)
            pre_snapshot = await snapshot_013_business_state(conn, is_pg=False)
    finally:
        await primary_eng.dispose()

    assert pre_snapshot["alembic_version"] == "013"
    assert pre_snapshot["projections"][0][2] is None and pre_snapshot["projections"][2][2] is None

    await asyncio.to_thread(sqlite_backup_file, drill_primary, drill_backup)
    await asyncio.to_thread(run_alembic_cmd, drill_env, "upgrade", "head")
    await asyncio.to_thread(run_alembic_cmd, drill_env, "check")

    primary_after_eng = create_async_engine(f"sqlite+aiosqlite:///{drill_primary}")
    try:
        async with primary_after_eng.begin() as conn:
            await assert_backfill_for_seed(conn, "013", is_pg=False)
            post_snapshot = await snapshot_013_business_state(conn, is_pg=False)
    finally:
        await primary_after_eng.dispose()

    assert post_snapshot["alembic_version"] == "019"
    assert post_snapshot["spaces"] == pre_snapshot["spaces"]
    assert post_snapshot["space_agents"] == pre_snapshot["space_agents"]
    assert post_snapshot["audits"] == pre_snapshot["audits"]
    assert post_snapshot["projections"][0][2] is not None and post_snapshot["projections"][2][2] is not None

    await asyncio.to_thread(sqlite_backup_file, drill_backup, drill_restored)
    restored_eng = create_async_engine(f"sqlite+aiosqlite:///{drill_restored}")
    try:
        async with restored_eng.begin() as conn:
            restored_snapshot = await snapshot_013_business_state(conn, is_pg=False)
    finally:
        await restored_eng.dispose()

    assert restored_snapshot == pre_snapshot

    staged_path = tmp_path / "stage0c-staged.db"
    staged_env = sqlite_alembic_env(staged_path)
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
    """一次性隔离 PostgreSQL 库：三角色矩阵、隔离库备份恢复演练、同名错误索引负向漂移检测与运行时 RLS 最小权限验证。"""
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
    backup_db = f"yp_stage0_bak_{suffix}"
    migration_role = f"yp_stage0_mig_{suffix}"
    migration_pwd = f"Mig_{suffix}_Pass!"
    runtime_role = f"yp_stage0_rt_{suffix}"
    runtime_pwd = f"Rt_{suffix}_Pass!"

    try:
        admin_row = await admin_conn.fetchrow(
            "SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1",
            pg_admin_user,
        )
        assert admin_row is not None
        print(f"[0C-PG-ROLE] init_admin={admin_row['rolname']} rolsuper={admin_row['rolsuper']} rolbypassrls={admin_row['rolbypassrls']}")

        await admin_conn.execute(f"CREATE ROLE \"{migration_role}\" LOGIN PASSWORD '{migration_pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
        await admin_conn.execute(f"CREATE ROLE \"{runtime_role}\" LOGIN PASSWORD '{runtime_pwd}' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS")
        await admin_conn.execute(f'CREATE DATABASE "{temp_db}" OWNER "{migration_role}" TEMPLATE template0 ENCODING \'UTF8\'')

        mig_row = await admin_conn.fetchrow("SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1", migration_role)
        rt_row = await admin_conn.fetchrow("SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1", runtime_role)
        assert mig_row is not None and mig_row["rolsuper"] is False and mig_row["rolbypassrls"] is False
        assert rt_row is not None and rt_row["rolsuper"] is False and rt_row["rolbypassrls"] is False
        print(
            f"[0C-PG-ROLE] migration_owner={mig_row['rolname']} rolsuper={mig_row['rolsuper']} rolbypassrls={mig_row['rolbypassrls']} | "
            f"runtime_role={rt_row['rolname']} rolsuper={rt_row['rolsuper']} rolbypassrls={rt_row['rolbypassrls']}"
        )

        # 管理员在目标库中仅预装扩展并将 public 模式所有权交给非超管迁移角色，后续全部迁移与 DDL 均由非超管迁移角色独立执行
        admin_db_conn = await asyncpg.connect(
            host=pg_host,
            port=pg_port,
            user=pg_admin_user,
            password=pg_admin_pwd,
            database=temp_db,
            timeout=5.0,
        )
        try:
            await admin_db_conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
            await admin_db_conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            await admin_db_conn.execute(f'ALTER SCHEMA public OWNER TO "{migration_role}"')
        finally:
            await admin_db_conn.close()

        pg_alembic_env = {
            **os.environ,
            "DB_BACKEND": "postgresql",
            "POSTGRESQL_HOSTNAME": pg_host,
            "POSTGRESQL_PORT": str(pg_port),
            "POSTGRESQL_USERNAME": migration_role,
            "POSTGRES_USER": migration_role,
            "POSTGRESQL_PASSWORD": migration_pwd,
            "POSTGRES_PASSWORD": migration_pwd,
            "POSTGRESQL_DATABASE": temp_db,
            "POSTGRES_DB": temp_db,
        }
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

        # 仅造数与读回验证事务显式设置 app.bypass_rls；所有 Alembic 迁移子进程均不依赖外层会话或超级用户权限
        async def _owner_tx(fn: Callable[[AsyncConnection], Awaitable[Any]]) -> Any:
            async with owner_engine.begin() as conn:
                await conn.execute(text("SELECT set_config('app.bypass_rls', 'on', true)"))
                return await fn(conn)

        try:
            # 1) 由非超管迁移角色独立演练 empty / 007 / 008 / 010 / 012 / 013 直达 head + 严格 alembic check
            for start_rev in SUPPORTED_START_REVISIONS:
                if start_rev == "013":
                    # 013 -> 014 隔离库实际备份恢复演练：备份升级前 013 全量状态至独立库，验证升级效果与备份库完整还原
                    await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "upgrade", "013")
                    await _owner_tx(lambda conn: seed_multitenant_at_revision(conn, "013", is_pg=True))
                    pre_pg_snapshot = await _owner_tx(lambda conn: snapshot_013_business_state(conn, is_pg=True))
                    assert pre_pg_snapshot["alembic_version"] == "013"
                    assert pre_pg_snapshot["projections"][0][2] is None and pre_pg_snapshot["projections"][2][2] is None

                    await owner_engine.dispose()
                    await admin_conn.execute(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                        temp_db,
                    )
                    await admin_conn.execute(f'CREATE DATABASE "{backup_db}" TEMPLATE "{temp_db}" OWNER "{migration_role}"')

                    await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "upgrade", "head")
                    await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")
                    await _owner_tx(lambda conn: assert_backfill_for_seed(conn, "013", is_pg=True))
                    post_pg_snapshot = await _owner_tx(lambda conn: snapshot_013_business_state(conn, is_pg=True))
                    assert post_pg_snapshot["alembic_version"] == "019"
                    assert post_pg_snapshot["spaces"] == pre_pg_snapshot["spaces"]
                    assert post_pg_snapshot["space_agents"] == pre_pg_snapshot["space_agents"]
                    assert post_pg_snapshot["audits"] == pre_pg_snapshot["audits"]
                    assert post_pg_snapshot["projections"][0][2] is not None and post_pg_snapshot["projections"][2][2] is not None

                    # 降级 014 -> 013 -> 014 验证幂等往返且权限/审批不受损
                    await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "downgrade", "013")
                    await _owner_tx(lambda conn: assert_backfill_for_seed(conn, "013", is_pg=True))
                    await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "upgrade", "head")
                    await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")

                    # 连接独立备份库比对权限、审批、审计（含 NULL tenant_id）、向量与租户归属与升级前完全一致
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
                            restored_pg_snapshot = await snapshot_013_business_state(bak_conn, is_pg=True)
                    finally:
                        await bak_engine.dispose()
                    assert restored_pg_snapshot == pre_pg_snapshot
                else:
                    await exercise_direct_upgrade_to_head(pg_alembic_env, _owner_tx, start_revision=start_rev, is_pg=True)
                await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "downgrade", "base")

            # 2) 由非超管迁移角色分段执行独立 Alembic 进程（007→008→009→010→011→head）+ head→011→head 降级往返与全样本复核
            await _run_step_by_step_transactions(
                pg_alembic_env,
                _owner_tx,
                is_pg=True,
                expected_pg_owner=migration_role,
            )

            # 3) 负向漂移检测 A：注入未知索引后 alembic check 必须非零失败并精确报出
            async with owner_engine.begin() as conn:
                await conn.execute(text("CREATE INDEX ix_tmp_unknown_drift_probe ON yp_collab_space (title)"))
            try:
                drift_res = await asyncio.to_thread(run_alembic_raw, pg_alembic_env, "check")
                assert drift_res.returncode != 0, "未知索引漂移未被 alembic check 拦截"
                assert "ix_tmp_unknown_drift_probe" in (drift_res.stdout + "\n" + drift_res.stderr)
            finally:
                async with owner_engine.begin() as conn:
                    await conn.execute(text("DROP INDEX IF EXISTS ix_tmp_unknown_drift_probe"))
            await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")

            # 4) 负向漂移检测 B/C（0-P2-01）：完全删除扩展索引 & 替换为同名 B-tree(id) 均必须被 alembic check 拦截，恢复正确 HNSW 后重新通过
            try:
                async with owner_engine.begin() as conn:
                    await conn.execute(text("DROP INDEX ix_yp_memory_projection_hnsw_768"))
                    verified_after_drop = await conn.run_sync(verified_pg_extension_indexes)
                    assert ("yp_memory_projection", "ix_yp_memory_projection_hnsw_768") not in verified_after_drop
                drop_res = await asyncio.to_thread(run_alembic_raw, pg_alembic_env, "check")
                assert drop_res.returncode != 0, "完全缺失扩展索引 ix_yp_memory_projection_hnsw_768 未被 alembic check 拦截"
                assert "ix_yp_memory_projection_hnsw_768" in (drop_res.stdout + "\n" + drop_res.stderr)

                async with owner_engine.begin() as conn:
                    await conn.execute(text("CREATE INDEX ix_yp_memory_projection_hnsw_768 ON yp_memory_projection (id)"))
                    verified_after_tamper = await conn.run_sync(verified_pg_extension_indexes)
                    assert ("yp_memory_projection", "ix_yp_memory_projection_hnsw_768") not in verified_after_tamper
                tamper_res = await asyncio.to_thread(run_alembic_raw, pg_alembic_env, "check")
                assert tamper_res.returncode != 0, "同名普通 B-tree 替换 HNSW 索引未被 alembic check 拦截"
                assert "ix_yp_memory_projection_hnsw_768" in (tamper_res.stdout + "\n" + tamper_res.stderr)
            finally:
                async with owner_engine.begin() as conn:
                    await conn.execute(text("DROP INDEX IF EXISTS ix_yp_memory_projection_hnsw_768"))
                    await conn.execute(
                        text(
                            "CREATE INDEX ix_yp_memory_projection_hnsw_768 "
                            "ON yp_memory_projection "
                            "USING hnsw ((embedding::vector(768)) vector_cosine_ops) "
                            "WHERE vector_dims(embedding) = 768"
                        )
                    )
            await asyncio.to_thread(run_alembic_cmd, pg_alembic_env, "check")

            # 5) 由非超管表主授予非特权运行角色最小 DML 权限（无 DDL / 无 SUPERUSER / 无 BYPASSRLS）
            async with owner_engine.begin() as conn:
                await conn.execute(text(f'GRANT USAGE ON SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO "{runtime_role}"'))
        finally:
            await owner_engine.dispose()

        # 6) 使用非特权运行角色实测 ORM、批量写、原生 SQL RLS 硬拦截、事务内切换作用域及受控跨租户维护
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
        for db_name in (backup_db, temp_db):
            await admin_conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                db_name,
            )
            await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{runtime_role}"')
        await admin_conn.execute(f'DROP ROLE IF EXISTS "{migration_role}"')
        await admin_conn.close()
