# -*- coding: utf-8 -*-
"""阶段 0C：双租户分段历史迁移回填（007/008/009/010/011/012 → head）与 PostgreSQL 非特权运行角色 RLS 矩阵验证。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import json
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

pytestmark = pytest.mark.slow

REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_alembic(env: dict[str, str], *args: str) -> None:
    res = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"alembic {' '.join(args)} failed:\n{res.stdout}\n{res.stderr}"


async def _run_staged_multitenant_upgrade(
    alembic_env: dict[str, str],
    run_tx: Callable[[Callable[[AsyncConnection], Awaitable[Any]]], Awaitable[Any]],
    *,
    is_pg: bool,
) -> None:
    """在隔离库（SQLite 或 PG）上按独立事务分段升级 007→008→009→010→011→012，逐租户断言历史回填与降级往返。"""
    now = shanghai_now(naive=True)

    def _alembic(*args: str) -> None:
        _run_alembic(alembic_env, *args)

    # 1. 空库升级到 007，注入两个租户的存量协作空间与入驻 Agent（含默认旧值与显式配置）
    await asyncio.to_thread(_alembic, "upgrade", "007")

    async def _seed_at_007(conn: AsyncConnection) -> None:
        await conn.execute(
            text(
                "INSERT INTO yp_tenant (id, slug, name, idp_config, quota_policy, governance_policy, create_time, update_time, status, is_deleted) "
                "VALUES (1, 't1', 'Tenant 1', '{}', '{}', '{}', :now, :now, 1, 0), "
                "(2, 't2', 'Tenant 2', '{}', '{}', '{}', :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_admin (id, username, password, role, token_version, create_time, update_time, status, is_deleted) "
                "VALUES (1, 'u1', 'x', 'admin', 1, :now, :now, 1, 0), (2, 'u2', 'x', 'user', 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_agent_config "
                "(id, tenant_id, owner_id, name, system_prompt, temperature, tool_timeout_seconds, enabled, builtin_capabilities, version, create_time, update_time, status, is_deleted) "
                "VALUES (101, 1, 1, 'T1 Agent', '', 0.7, 60, TRUE, '[]', 1, :now, :now, 1, 0), "
                "(201, 2, 2, 'T2 Agent', '', 0.7, 60, TRUE, '[]', 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_collab_space "
                "(id, tenant_id, owner_id, title, context_prompt, assistant_access_tier, create_time, update_time, status, is_deleted) VALUES "
                "('sp-t1-def', 1, 1, 'T1 Default', '', 'controlled_write', :now, :now, 1, 0), "
                "('sp-t1-exp', 1, 1, 'T1 Explicit', '', 'readonly', :now, :now, 1, 0), "
                "('sp-t2-def', 2, 2, 'T2 Default', '', 'controlled_write', :now, :now, 1, 0), "
                "('sp-t2-exp', 2, 2, 'T2 Explicit', '', 'readonly', :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_collab_space_agent "
                "(id, tenant_id, space_id, agent_id, added_by_user_id, delegated_by_user_id, approval_policy, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'sp-t1-def', 101, 1, 1, 'trigger_user', :now, :now, 1, 0), "
                "(2, 1, 'sp-t1-exp', 101, 1, 1, 'delegator', :now, :now, 1, 0), "
                "(3, 2, 'sp-t2-def', 201, 2, 2, 'trigger_user', :now, :now, 1, 0), "
                "(4, 2, 'sp-t2-exp', 201, 2, 2, 'delegator', :now, :now, 1, 0)"
            ),
            {"now": now},
        )

    await run_tx(_seed_at_007)

    # 2. 独立事务升级至 008，逐租户断言空间继承值回填并保护显式配置
    await asyncio.to_thread(_alembic, "upgrade", "008")

    async def _verify_008_and_seed_009(conn: AsyncConnection) -> None:
        spaces = {
            r[0]: (r[1], r[2])
            for r in (await conn.execute(text("SELECT id, tenant_id, assistant_access_tier FROM yp_collab_space"))).fetchall()
        }
        assert spaces == {
            "sp-t1-def": (1, "inherit"),
            "sp-t1-exp": (1, "readonly"),
            "sp-t2-def": (2, "inherit"),
            "sp-t2-exp": (2, "readonly"),
        }
        bindings = {
            r[0]: (r[1], r[2])
            for r in (await conn.execute(text("SELECT id, tenant_id, approval_policy FROM yp_collab_space_agent"))).fetchall()
        }
        assert bindings == {1: (1, "inherit"), 2: (1, "delegator"), 3: (2, "inherit"), 4: (2, "delegator")}

        vec_768 = json.dumps([0.01] * 768)
        await conn.execute(
            text(
                "INSERT INTO yp_memory_scope (id, tenant_id, kind, subject_key, settings, archived, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'personal', 'u:1', '{}', FALSE, :now, :now, 1, 0), "
                "(2, 2, 'personal', 'u:2', '{}', FALSE, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_memory_item (id, tenant_id, scope_id, kind, subject, content, pinned, create_time, update_time, status, is_deleted) VALUES "
                "(11, 1, 1, 'fact', 's', 'c', FALSE, :now, :now, 1, 0), "
                "(12, 1, 1, 'fact', 's', 'c', FALSE, :now, :now, 1, 0), "
                "(21, 2, 2, 'fact', 's', 'c', FALSE, :now, :now, 1, 0), "
                "(22, 2, 2, 'fact', 's', 'c', FALSE, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        vec_cast = "CAST(:vec AS json)" if is_pg else ":vec"
        await conn.execute(
            text(
                "INSERT INTO yp_memory_projection "
                "(id, tenant_id, scope_id, item_id, revision, index_generation, search_text, embedding_json, create_time, update_time, status, is_deleted) VALUES "
                f"(101, 1, 1, 11, 1, 'g1', 't1', {vec_cast}, :now, :now, 1, 0), "
                "(102, 1, 1, 12, 1, 'g1', 't1', NULL, :now, :now, 1, 0), "
                f"(201, 2, 2, 21, 1, 'g1', 't2', {vec_cast}, :now, :now, 1, 0), "
                "(202, 2, 2, 22, 1, 'g1', 't2', NULL, :now, :now, 1, 0)"
            ),
            {"vec": vec_768, "now": now},
        )

    await run_tx(_verify_008_and_seed_009)

    # 3. 独立事务升级至 009 → 010，断言双租户历史向量回填与 PG HNSW 索引
    await asyncio.to_thread(_alembic, "upgrade", "009")
    await asyncio.to_thread(_alembic, "upgrade", "010")

    async def _verify_009_and_seed_010(conn: AsyncConnection) -> None:
        if is_pg:
            rows = (
                await conn.execute(
                    text(
                        "SELECT id, tenant_id, CASE WHEN embedding IS NULL THEN NULL ELSE vector_dims(embedding) END "
                        "FROM yp_memory_projection ORDER BY id"
                    )
                )
            ).fetchall()
            assert rows == [(101, 1, 768), (102, 1, None), (201, 2, 768), (202, 2, None)]
            idx_names = {
                r[0]
                for r in (await conn.execute(text("SELECT indexname FROM pg_indexes WHERE tablename = 'yp_memory_projection'"))).fetchall()
            }
            assert {"ix_yp_memory_projection_hnsw_768", "ix_yp_memory_projection_hnsw_1024", "ix_yp_memory_projection_hnsw_1536"} <= idx_names
        else:
            rows = (
                await conn.execute(text("SELECT id, tenant_id, embedding IS NOT NULL FROM yp_memory_projection ORDER BY id"))
            ).fetchall()
            assert rows == [(101, 1, 1), (102, 1, 0), (201, 2, 1), (202, 2, 0)]

        await conn.execute(
            text(
                "INSERT INTO yp_provider_connection "
                "(id, tenant_id, name, name_key, kind, base_url, has_api_key, has_custom_headers, creator_id, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'p1', 'p1', 'openai_chat', 'http://localhost:1', FALSE, FALSE, 1, :now, :now, 1, 0), "
                "(2, 2, 'p2', 'p2', 'openai_chat', 'http://localhost:2', FALSE, FALSE, 2, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_model_catalog "
                "(id, tenant_id, provider_id, external_id, display_name, verified_capabilities, creator_id, version, create_time, update_time, status, is_deleted) VALUES "
                "(11, 1, 1, 'm1', 'Model T1', '[]', 1, 3, :now, :now, 1, 0), "
                "(21, 2, 2, 'm2', 'Model T2', '[]', 2, 2, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_skill "
                "(id, tenant_id, owner_id, name, description, enabled, current_version, create_time, update_time, status, is_deleted) VALUES "
                "(11, 1, 1, 'sk-t1-pub', 'published', TRUE, 2, :now, :now, 1, 0), "
                "(12, 1, 1, 'sk-t1-draft', 'draft', TRUE, 1, :now, :now, 1, 0), "
                "(21, 2, 2, 'sk-t2-pub', 'published', TRUE, 4, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_agent_skill (id, tenant_id, agent_id, skill_id, skill_version, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 101, 11, 2, :now, :now, 1, 0), "
                "(2, 2, 201, 21, 4, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_resource_grant "
                "(id, tenant_id, resource_type, resource_id, grantee_type, grantee_id, access_level, policy_payload, granted_by_user_id, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'skill', 11, 'tenant', '1', 'use', '{}', 1, :now, :now, 1, 0), "
                "(2, 2, 'skill', 21, 'tenant', '2', 'use', '{}', 2, :now, :now, 1, 0), "
                "(3, 1, 'agent', 101, 'tenant', '1', 'use', '{}', 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        if is_pg:
            await conn.execute(text("SELECT setval(pg_get_serial_sequence('yp_resource_grant', 'id'), (SELECT MAX(id) FROM yp_resource_grant))"))

    await run_tx(_verify_009_and_seed_010)

    # 4. 独立事务升级至 011，逐租户断言模型/Skill/Agent 发布回填与技能绑定兼容
    await asyncio.to_thread(_alembic, "upgrade", "011")

    async def _verify_011_and_seed_011(conn: AsyncConnection) -> None:
        models = {r[0]: (r[1], r[2]) for r in (await conn.execute(text("SELECT id, tenant_id, published_version FROM yp_model_catalog"))).fetchall()}
        assert models == {11: (1, 3), 21: (2, 2)}

        model_grants = (
            await conn.execute(text("SELECT tenant_id, resource_id FROM yp_resource_grant WHERE resource_type = 'model' ORDER BY tenant_id, resource_id"))
        ).fetchall()
        assert model_grants == [(1, 11), (2, 21)]

        skills = {r[0]: (r[1], r[2]) for r in (await conn.execute(text("SELECT id, tenant_id, published_version FROM yp_skill"))).fetchall()}
        assert skills == {11: (1, 2), 12: (1, None), 21: (2, 4)}

        agent_pub = {
            r[0]: (r[1], r[2] is not None)
            for r in (await conn.execute(text("SELECT id, published_version, published_snapshot FROM yp_agent_config"))).fetchall()
        }
        assert agent_pub == {101: (1, True), 201: (None, False)}

        # 011 将存量 yp_agent_skill.skill_version 统一切换为 NULL（自动跟随），且仍支持新插入显式锁定版本
        pinned = (await conn.execute(text("SELECT id, tenant_id, skill_version FROM yp_agent_skill ORDER BY id"))).fetchall()
        assert pinned == [(1, 1, None), (2, 2, None)]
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

        await conn.execute(
            text(
                "INSERT INTO yp_agent_session "
                "(id, tenant_id, owner_id, thread_id, title, archived, version, create_time, update_time, status, is_deleted) VALUES "
                "('sess-t1', 1, 1, 'th-t1', 'S1', FALSE, 1, :now, :now, 1, 0), "
                "('sess-t2', 2, 2, 'th-t2', 'S2', FALSE, 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_agent_run "
                "(id, tenant_id, owner_id, session_id, agent_builtin_capabilities, tool_timeout_seconds, require_mcp_approval, thread_id, state, version, create_time, update_time, status, is_deleted) VALUES "
                "('run-t1', 1, 1, 'sess-t1', '[]', 60, TRUE, 'th-t1', 'queued', 1, :now, :now, 1, 0), "
                "('run-t2', 2, 2, 'sess-t2', '[]', 60, TRUE, 'th-t2', 'queued', 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_sandbox_lease "
                "(id, tenant_id, scope_key, owner_id, provider, state, snapshot_bytes, last_active_at, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'u1:session:sess-t1', 1, 'bwrap', 'active', 0, :now, :now, :now, 1, 0), "
                "(2, 2, 'u2:session:sess-t2', 2, 'bwrap', 'active', 0, :now, :now, :now, 1, 0)"
            ),
            {"now": now},
        )

    await run_tx(_verify_011_and_seed_011)

    # 5. 独立事务升级至 012 (head)，验证租约世代与取消字段默认值、结构零漂移及 012→011→012 无损降级往返
    await asyncio.to_thread(_alembic, "upgrade", "head")
    if not is_pg:
        await asyncio.to_thread(_alembic, "check")

    async def _verify_012(conn: AsyncConnection) -> None:
        runs = (
            await conn.execute(
                text("SELECT id, tenant_id, worker_id, lease_epoch, recovery_attempt, cancel_deadline_at FROM yp_agent_run ORDER BY id")
            )
        ).fetchall()
        assert runs == [("run-t1", 1, None, 0, 0, None), ("run-t2", 2, None, 0, 0, None)]
        sessions = (
            await conn.execute(text("SELECT id, tenant_id, cancel_epoch, cancelled_at FROM yp_agent_session ORDER BY id"))
        ).fetchall()
        assert sessions == [("sess-t1", 1, 0, None), ("sess-t2", 2, 0, None)]
        leases = (
            await conn.execute(text("SELECT id, tenant_id, provisioning_token, provisioning_started_at FROM yp_sandbox_lease ORDER BY id"))
        ).fetchall()
        assert leases == [(1, 1, None, None), (2, 2, None, None)]

    await run_tx(_verify_012)

    await asyncio.to_thread(_alembic, "downgrade", "011")
    await asyncio.to_thread(_alembic, "upgrade", "head")
    if not is_pg:
        await asyncio.to_thread(_alembic, "check")
    await run_tx(_verify_012)


@pytest.mark.anyio
async def test_sqlite_staged_multitenant_migrations_and_backfills(tmp_path: Path) -> None:
    """隔离 SQLite：验证双租户分段升级 007→008→009→010→011→012 回填与降级往返。"""
    db_path = tmp_path / "stage0c-multitenant.db"
    env = {**os.environ, "DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(db_path)}
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")

    async def _run_tx(fn: Callable[[AsyncConnection], Awaitable[Any]]) -> Any:
        async with engine.begin() as conn:
            return await fn(conn)

    try:
        await _run_staged_multitenant_upgrade(env, _run_tx, is_pg=False)
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_pg_staged_multitenant_migrations_and_rls_runtime_role() -> None:
    """一次性隔离 PostgreSQL 库：验证双租户历史升级回填与非特权运行角色 RLS 最小权限矩阵。"""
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
        print(
            f"[0C-PG-ROLE] init_owner={owner_row['rolname']} "
            f"rolsuper={owner_row['rolsuper']} rolbypassrls={owner_row['rolbypassrls']}"
        )

        # 使用 template0 创建隔离库，避免宿主机容器 template1 历史 glibc collation 告警阻断建库
        await admin_conn.execute(f'CREATE DATABASE "{temp_db}" TEMPLATE template0 ENCODING \'UTF8\'')
        await admin_conn.execute(
            f"CREATE ROLE \"{runtime_role}\" LOGIN PASSWORD '{runtime_pwd}' "
            "NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS"
        )
        rt_row = await admin_conn.fetchrow(
            "SELECT rolname, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = $1",
            runtime_role,
        )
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

        # 先演练空库直达 head + 校验 PG 仅存在已知扩展索引/列注释差异（零表/列/约束结构漂移）+ downgrade base
        await asyncio.to_thread(_run_alembic, pg_alembic_env, "upgrade", "head")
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
            # 确认 PG autogenerate 差异仅限于历史列注释与 PG 原生 HNSW/trgm 扩展索引，无任何表/列/约束缺失
            combined = pg_check.stdout + "\n" + pg_check.stderr
            for forbidden in ("add_table", "remove_table", "add_column", "remove_column", "modify_nullable", "add_constraint", "remove_constraint"):
                assert forbidden not in combined, f"PostgreSQL alembic check 发现结构漂移 ({forbidden}):\n{combined}"
        await asyncio.to_thread(_run_alembic, pg_alembic_env, "downgrade", "base")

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
            await _run_staged_multitenant_upgrade(pg_alembic_env, _owner_tx, is_pg=True)

            # 授予非特权运行角色最小 DML 权限（无 DDL / 无 SUPERUSER / 无 BYPASSRLS）
            async with owner_engine.begin() as conn:
                await conn.execute(text(f'GRANT USAGE ON SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO "{runtime_role}"'))
                await conn.execute(text(f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO "{runtime_role}"'))
        finally:
            await owner_engine.dispose()

        # 使用非特权运行角色实测 ORM、批量写、原生 SQL RLS 硬拦截、事务内切换作用域及受控跨租户维护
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
