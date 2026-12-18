# -*- coding: utf-8 -*-
"""阶段 0C 及后续存储迁移 PR 共用的双租户历史升级与回填校验夹具。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.models.base import shanghai_now

REPO_ROOT = Path(__file__).resolve().parents[2]
_REV_ORDER = ("empty", "007", "008", "009", "010", "011", "012", "013")


def run_alembic_cmd(env: dict[str, str], *args: str) -> None:
    res = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"alembic {' '.join(args)} failed:\n{res.stdout}\n{res.stderr}"


async def _ensure_base_tenants(conn: AsyncConnection, *, now: Any) -> None:
    existing = (await conn.execute(text("SELECT COUNT(*) FROM yp_tenant WHERE id IN (1, 2)"))).scalar_one()
    if existing:
        return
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
            "(id, tenant_id, owner_id, name, system_prompt, temperature, tool_timeout_seconds, enabled, "
            "builtin_capabilities, version, create_time, update_time, status, is_deleted) "
            "VALUES (101, 1, 1, 'T1 Agent', '', 0.7, 60, TRUE, '[]', 1, :now, :now, 1, 0), "
            "(201, 2, 2, 'T2 Agent', '', 0.7, 60, TRUE, '[]', 1, :now, :now, 1, 0)"
        ),
        {"now": now},
    )


async def seed_multitenant_at_revision(conn: AsyncConnection, revision: str, *, is_pg: bool) -> None:
    """按起始迁移版本写入双租户历史样本（同时覆盖历史默认值与显式配置）。"""
    now = shanghai_now(naive=True)
    await _ensure_base_tenants(conn, now=now)

    if revision == "007":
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
                "(id, tenant_id, space_id, agent_id, added_by_user_id, delegated_by_user_id, approval_policy, "
                "create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'sp-t1-def', 101, 1, 1, 'trigger_user', :now, :now, 1, 0), "
                "(2, 1, 'sp-t1-exp', 101, 1, 1, 'delegator', :now, :now, 1, 0), "
                "(3, 2, 'sp-t2-def', 201, 2, 2, 'trigger_user', :now, :now, 1, 0), "
                "(4, 2, 'sp-t2-exp', 201, 2, 2, 'delegator', :now, :now, 1, 0)"
            ),
            {"now": now},
        )
    elif revision == "008":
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
                "(id, tenant_id, scope_id, item_id, revision, index_generation, search_text, embedding_json, "
                "create_time, update_time, status, is_deleted) VALUES "
                f"(101, 1, 1, 11, 1, 'g1', 't1', {vec_cast}, :now, :now, 1, 0), "
                "(102, 1, 1, 12, 1, 'g1', 't1', NULL, :now, :now, 1, 0), "
                f"(201, 2, 2, 21, 1, 'g1', 't2', {vec_cast}, :now, :now, 1, 0), "
                "(202, 2, 2, 22, 1, 'g1', 't2', NULL, :now, :now, 1, 0)"
            ),
            {"vec": vec_768, "now": now},
        )
    elif revision == "010":
        await conn.execute(
            text(
                "INSERT INTO yp_provider_connection "
                "(id, tenant_id, name, name_key, kind, base_url, has_api_key, has_custom_headers, creator_id, "
                "create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'p1', 'p1', 'openai_chat', 'http://localhost:1', FALSE, FALSE, 1, :now, :now, 1, 0), "
                "(2, 2, 'p2', 'p2', 'openai_chat', 'http://localhost:2', FALSE, FALSE, 2, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_model_catalog "
                "(id, tenant_id, provider_id, external_id, display_name, verified_capabilities, creator_id, version, "
                "create_time, update_time, status, is_deleted) VALUES "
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
                "(id, tenant_id, resource_type, resource_id, grantee_type, grantee_id, access_level, policy_payload, "
                "granted_by_user_id, create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'skill', 11, 'tenant', '1', 'use', '{}', 1, :now, :now, 1, 0), "
                "(2, 2, 'skill', 21, 'tenant', '2', 'use', '{}', 2, :now, :now, 1, 0), "
                "(3, 1, 'agent', 101, 'tenant', '1', 'use', '{}', 1, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        if is_pg:
            await conn.execute(text("SELECT setval(pg_get_serial_sequence('yp_resource_grant', 'id'), (SELECT MAX(id) FROM yp_resource_grant))"))
    elif revision in ("011", "012"):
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
                "(id, tenant_id, owner_id, session_id, agent_builtin_capabilities, tool_timeout_seconds, "
                "require_mcp_approval, thread_id, state, version, create_time, update_time, status, is_deleted) VALUES "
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
        # 为 013 迁移构造 4 类 pending_interrupt_json 样本（JSON 'null' / SQL NULL / 非空对象 / 合法 JSON 字符串）
        jnull_expr = "CAST('null' AS json)" if is_pg else "'null'"
        jobj_expr = 'CAST(\'{"kind":"tool_approval"}\' AS json)' if is_pg else '\'{"kind":"tool_approval"}\''
        jstr_expr = "CAST('\"literal-str\"' AS json)" if is_pg else "'\"literal-str\"'"
        await conn.execute(
            text(
                "INSERT INTO yp_run_step_snapshot "
                "(id, tenant_id, thread_id, run_id, owner_id, node_name, step_index, messages_json, state_json, "
                "pending_interrupt_json, create_time, update_time, status, is_deleted) VALUES "
                f"('snap-t1-jnull', 1, 'th-t1', 'run-t1', 1, 'model', 1, '[]', '{{}}', {jnull_expr}, :now, :now, 1, 0), "
                "('snap-t1-sqlnull', 1, 'th-t1', 'run-t1', 1, 'model', 2, '[]', '{}', NULL, :now, :now, 1, 0), "
                f"('snap-t1-obj', 1, 'th-t1', 'run-t1', 1, 'action', 3, '[]', '{{}}', {jobj_expr}, :now, :now, 1, 0), "
                f"('snap-t2-jnull', 2, 'th-t2', 'run-t2', 2, 'model', 1, '[]', '{{}}', {jnull_expr}, :now, :now, 1, 0), "
                f"('snap-t2-str', 2, 'th-t2', 'run-t2', 2, 'model', 2, '[]', '{{}}', {jstr_expr}, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
    else:
        raise ValueError(f"不支持的种子版本: {revision}")


async def assert_backfill_for_seed(conn: AsyncConnection, seeded_revision: str, *, is_pg: bool) -> None:
    """逐租户断言指定起始版本的数据在升级后回填内容与数量完全准确。"""
    if seeded_revision == "007":
        spaces = {r[0]: (r[1], r[2]) for r in (await conn.execute(text("SELECT id, tenant_id, assistant_access_tier FROM yp_collab_space"))).fetchall()}
        assert spaces == {"sp-t1-def": (1, "inherit"), "sp-t1-exp": (1, "readonly"), "sp-t2-def": (2, "inherit"), "sp-t2-exp": (2, "readonly")}
        bindings = {r[0]: (r[1], r[2]) for r in (await conn.execute(text("SELECT id, tenant_id, approval_policy FROM yp_collab_space_agent"))).fetchall()}
        assert bindings == {1: (1, "inherit"), 2: (1, "delegator"), 3: (2, "inherit"), 4: (2, "delegator")}
    elif seeded_revision == "008":
        if is_pg:
            rows = (
                await conn.execute(
                    text("SELECT id, tenant_id, CASE WHEN embedding IS NULL THEN NULL ELSE vector_dims(embedding) END FROM yp_memory_projection ORDER BY id")
                )
            ).fetchall()
            assert rows == [(101, 1, 768), (102, 1, None), (201, 2, 768), (202, 2, None)]
            idx_names = {r[0] for r in (await conn.execute(text("SELECT indexname FROM pg_indexes WHERE tablename = 'yp_memory_projection'"))).fetchall()}
            assert {"ix_yp_memory_projection_hnsw_768", "ix_yp_memory_projection_hnsw_1024", "ix_yp_memory_projection_hnsw_1536"} <= idx_names
        else:
            rows = (await conn.execute(text("SELECT id, tenant_id, embedding IS NOT NULL FROM yp_memory_projection ORDER BY id"))).fetchall()
            assert rows == [(101, 1, 1), (102, 1, 0), (201, 2, 1), (202, 2, 0)]
    elif seeded_revision == "010":
        models = {r[0]: (r[1], r[2]) for r in (await conn.execute(text("SELECT id, tenant_id, published_version FROM yp_model_catalog"))).fetchall()}
        assert models == {11: (1, 3), 21: (2, 2)}
        model_grants = (
            await conn.execute(text("SELECT tenant_id, resource_id FROM yp_resource_grant WHERE resource_type = 'model' ORDER BY tenant_id, resource_id"))
        ).fetchall()
        assert model_grants == [(1, 11), (2, 21)]
        skills = {
            r[0]: (r[1], r[2]) for r in (await conn.execute(text("SELECT id, tenant_id, published_version FROM yp_skill WHERE id IN (11, 12, 21)"))).fetchall()
        }
        assert skills == {11: (1, 2), 12: (1, None), 21: (2, 4)}
        agent_pub = {
            r[0]: (r[1], r[2] is not None)
            for r in (await conn.execute(text("SELECT id, published_version, published_snapshot FROM yp_agent_config"))).fetchall()
        }
        assert agent_pub == {101: (1, True), 201: (None, False)}
        pinned = (await conn.execute(text("SELECT id, tenant_id, skill_version FROM yp_agent_skill WHERE id IN (1, 2) ORDER BY id"))).fetchall()
        assert pinned == [(1, 1, None), (2, 2, None)]
    elif seeded_revision in ("011", "012"):
        runs = (
            await conn.execute(text("SELECT id, tenant_id, worker_id, lease_epoch, recovery_attempt, cancel_deadline_at FROM yp_agent_run ORDER BY id"))
        ).fetchall()
        assert runs == [("run-t1", 1, None, 0, 0, None), ("run-t2", 2, None, 0, 0, None)]
        sessions = (await conn.execute(text("SELECT id, tenant_id, cancel_epoch, cancelled_at FROM yp_agent_session ORDER BY id"))).fetchall()
        assert sessions == [("sess-t1", 1, 0, None), ("sess-t2", 2, 0, None)]
        leases = (await conn.execute(text("SELECT id, tenant_id, provisioning_token, provisioning_started_at FROM yp_sandbox_lease ORDER BY id"))).fetchall()
        assert leases == [(1, 1, None, None), (2, 2, None, None)]
        # 验证 013：JSON 'null' 均归一化为 SQL NULL，SQL NULL / 非空对象 / 合法字符串完整保留
        snaps = {
            r[0]: (r[1], r[2])
            for r in (
                await conn.execute(text("SELECT id, pending_interrupt_json IS NULL, pending_interrupt_json FROM yp_run_step_snapshot ORDER BY id"))
            ).fetchall()
        }
        assert snaps["snap-t1-jnull"][0] in (True, 1) and snaps["snap-t1-jnull"][1] is None
        assert snaps["snap-t1-sqlnull"][0] in (True, 1) and snaps["snap-t1-sqlnull"][1] is None
        assert snaps["snap-t2-jnull"][0] in (True, 1) and snaps["snap-t2-jnull"][1] is None
        assert snaps["snap-t1-obj"][0] in (False, 0)
        obj_val = snaps["snap-t1-obj"][1]
        assert (json.loads(obj_val) if isinstance(obj_val, str) else obj_val) == {"kind": "tool_approval"}
        assert snaps["snap-t2-str"][0] in (False, 0)
        str_val = snaps["snap-t2-str"][1]
        assert (str_val if is_pg else json.loads(str_val)) == "literal-str"
    else:
        raise ValueError(f"不支持的回填校验版本: {seeded_revision}")


async def exercise_direct_upgrade_to_head(
    alembic_env: dict[str, str],
    run_tx: Callable[[Callable[[AsyncConnection], Awaitable[Any]]], Awaitable[Any]],
    *,
    start_revision: str,
    is_pg: bool,
) -> None:
    """独立演练从指定起始版本（empty / 007 / 008 / 010 / 012）直达 head 的双租户升级与回填。"""
    assert start_revision in _REV_ORDER
    if start_revision == "empty":
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
        if not is_pg:
            await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
        return

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", start_revision)
    await run_tx(lambda conn: seed_multitenant_at_revision(conn, start_revision, is_pg=is_pg))
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
    if not is_pg:
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
    await run_tx(lambda conn: assert_backfill_for_seed(conn, start_revision, is_pg=is_pg))
