# -*- coding: utf-8 -*-
"""阶段 0C 及后续存储迁移 PR 共用的双租户历史升级、显式配置保护、备份快照比对与回填校验夹具。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.core.enums.space import resolve_space_access_tier, resolve_space_approval_policy
from app.models.base import shanghai_datetime, shanghai_now
from migrations.helpers import (
    expected_pg_extension_indexes,
    inspect_unprovable_space_defaults,
    verified_pg_extension_indexes,
)
from tests.support.paths import REPO_ROOT

SUPPORTED_START_REVISIONS: tuple[str, ...] = ("empty", "007", "008", "010", "012", "013")

# 使用二进制 float32 精确可表示的 768 维不同向量，确保 PG pgvector（float4）与 SQLite 逐元素精确比对
_VEC_T1: tuple[float, ...] = tuple(0.125 * ((i % 6) + 1) for i in range(768))
_VEC_T2: tuple[float, ...] = tuple(0.0625 * ((i % 7) + 2) for i in range(768))

# 014 前向修复验证用的确定性历史时间点（上海本地无时区时间，由 SQLite/PG 分别绑定）
_PRE_004_TS = datetime(2026, 12, 15, 8, 0, 0)
_PRE_004_MODIFIED_TS = datetime(2026, 12, 15, 9, 0, 0)
_POST_004_PRE_008_TS = datetime(2026, 12, 16, 0, 0, 0)
_POST_008_TS = datetime(2026, 12, 17, 10, 0, 0)


def sqlite_alembic_env(db_path: Path) -> dict[str, str]:
    """构造隔离 SQLite 的 Alembic 子进程参数环境（经 `-x db_url=...` 传递，零 DB_BACKEND/SQLITE_DATABASE 依赖）。"""
    return {
        **os.environ,
        "_ALEMBIC_DB_URL": f"sqlite+aiosqlite:///{db_path}",
    }


def run_alembic_raw(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    """执行统一 Alembic 子进程入口并返回完整执行结果（供正向与负向漂移检测共用）。"""
    proc_env = dict(env)
    db_url = proc_env.pop("_ALEMBIC_DB_URL", None)
    cmd = [sys.executable, "-m", "alembic"]
    if db_url:
        cmd.extend(["-x", f"db_url={db_url}"])
    cmd.extend(args)
    return subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=proc_env,
        capture_output=True,
        text=True,
        check=False,
    )


def run_alembic_cmd(env: dict[str, str], *args: str) -> None:
    """执行统一 Alembic 子进程命令并严格要求退出码为 0。"""
    res = run_alembic_raw(env, *args)
    assert res.returncode == 0, f"alembic {' '.join(args)} failed (rc={res.returncode}):\n{res.stdout}\n{res.stderr}"


def sqlite_backup_file(src: Path, dst: Path) -> None:
    """使用 sqlite3 原生在线 backup API 备份/恢复完整 SQLite 数据库文件。"""
    with sqlite3.connect(src) as src_conn, sqlite3.connect(dst) as dst_conn:
        src_conn.backup(dst_conn)


def _parse_vector_text(raw: Any) -> list[float]:
    assert isinstance(raw, str), f"向量文本应为字符串，实际为 {type(raw)!r}: {raw!r}"
    parsed = json.loads(raw)
    assert isinstance(parsed, list)
    return [float(v) for v in parsed]


async def snapshot_013_business_state(conn: AsyncConnection, *, is_pg: bool) -> dict[str, Any]:
    """捕获 013 升级前后关键业务表（权限、审批、审计、向量与租户归属）完整快照，用于备份恢复一致性比对。"""
    rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
    spaces = [
        (
            str(r[0]),
            int(r[1]),
            str(r[2]),
            str(r[3]),
            resolve_space_access_tier(str(r[3]), space_default_tier=str(r[2])),
            str(r[4]),
        )
        for r in (
            await conn.execute(
                text("SELECT id, tenant_id, default_access_tier, assistant_access_tier, default_approval_policy FROM yp_collab_space ORDER BY id")
            )
        ).fetchall()
    ]
    space_agents = [
        (
            int(r[0]),
            int(r[1]),
            str(r[2]),
            int(r[3]),
            str(r[4]),
            resolve_space_approval_policy(str(r[4]), space_default_policy=str(r[5])),
        )
        for r in (
            await conn.execute(
                text(
                    "SELECT sa.id, sa.tenant_id, sa.space_id, sa.agent_id, sa.approval_policy, s.default_approval_policy "
                    "FROM yp_collab_space_agent sa JOIN yp_collab_space s ON s.id = sa.space_id ORDER BY sa.id"
                )
            )
        ).fetchall()
    ]
    audits = [
        (int(r[0]), None if r[1] is None else int(r[1]), str(r[2]), None if r[3] is None else str(r[3]))
        for r in (await conn.execute(text("SELECT id, tenant_id, action, subject_hash FROM yp_audit_event ORDER BY id"))).fetchall()
    ]
    emb_col = "CASE WHEN embedding IS NULL THEN NULL ELSE embedding::text END" if is_pg else "embedding"
    if is_pg:
        has_proj = bool((await conn.execute(text("SELECT to_regclass('yp_memory_projection') IS NOT NULL"))).scalar_one())
    else:
        has_proj = bool(
            (await conn.execute(text("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='yp_memory_projection'"))).scalar_one()
        )
    if has_proj:
        projections = [
            (
                int(r[0]),
                int(r[1]),
                None if r[2] is None else _parse_vector_text(r[2]),
            )
            for r in (
                await conn.execute(
                    text(f"SELECT item_id, tenant_id, {emb_col} FROM yp_memory_projection ORDER BY item_id")
                )
            ).fetchall()
        ]
    else:
        projections = [
            (
                int(r[0]),
                int(r[1]),
                None if r[2] is None else _parse_vector_text(r[2]),
            )
            for r in (await conn.execute(text(f"SELECT id, tenant_id, {emb_col} FROM yp_memory_item ORDER BY id"))).fetchall()
        ]
    return {
        "alembic_version": str(rev),
        "spaces": spaces,
        "space_agents": space_agents,
        "audits": audits,
        "projections": projections,
    }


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
    """按起始迁移版本写入双租户历史样本（覆盖与待回填值相同的合法显式配置、历史审计与跨租户向量）。"""
    now = shanghai_datetime(shanghai_now(naive=True), naive=not is_pg)
    await _ensure_base_tenants(conn, now=now)

    if revision == "007":
        # 构造与旧 008 待回填值相同的合法显式设置（空间默认 auto_approve/space_admin，助手显式 controlled_write，单员显式 trigger_user），
        # 验证经 008 与 head 后绝不静默放宽权限或改变审批人，同时覆盖合法的 read_only / agent_owner / inherit。
        await conn.execute(
            text(
                "INSERT INTO yp_collab_space "
                "(id, tenant_id, owner_id, title, context_prompt, default_access_tier, default_approval_policy, assistant_access_tier, "
                "create_time, update_time, status, is_deleted) VALUES "
                "('sp-t1-guard', 1, 1, 'T1 Explicit ControlledWrite', '', 'auto_approve', 'space_admin', 'controlled_write', :now, :now, 1, 0), "
                "('sp-t1-ro', 1, 1, 'T1 Explicit ReadOnly', '', 'controlled_write', 'trigger_user', 'read_only', :now, :now, 1, 0), "
                "('sp-t2-guard', 2, 2, 'T2 Unaudited ControlledWrite', '', 'auto_approve', 'space_admin', 'controlled_write', :now, :now, 1, 0), "
                "('sp-t2-inh', 2, 2, 'T2 Inherit', '', 'controlled_write', 'trigger_user', 'inherit', :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        t1_guard_digest = hashlib.sha256(b"sp-t1-guard").hexdigest()
        await conn.execute(
            text(
                "INSERT INTO yp_audit_event (id, tenant_id, action, actor_id, subject_hash, create_time, update_time, status, is_deleted) VALUES "
                "(10, 1, 'space.assistant.updated', 1, :digest, :now, :now, 1, 0)"
            ),
            {"digest": t1_guard_digest, "now": now},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_collab_space_agent "
                "(id, tenant_id, space_id, agent_id, added_by_user_id, delegated_by_user_id, approval_policy, "
                "create_time, update_time, status, is_deleted) VALUES "
                "(1, 1, 'sp-t1-guard', 101, 1, 1, 'trigger_user', :now, :now, 1, 0), "
                "(2, 1, 'sp-t1-ro', 101, 1, 1, 'agent_owner', :now, :now, 1, 0), "
                "(3, 2, 'sp-t2-guard', 201, 2, 2, 'trigger_user', :now, :now, 1, 0), "
                "(4, 2, 'sp-t2-inh', 201, 2, 2, 'inherit', :now, :now, 1, 0)"
            ),
            {"now": now},
        )
    elif revision == "008":
        vec_t1_json = json.dumps(list(_VEC_T1), separators=(",", ":"))
        vec_t2_json = json.dumps(list(_VEC_T2), separators=(",", ":"))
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
                "INSERT INTO yp_memory_item "
                "(id, tenant_id, scope_id, kind, subject, content, state, pinned, create_time, update_time, status, is_deleted) VALUES "
                "(11, 1, 1, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0), "
                "(12, 1, 1, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0), "
                "(21, 2, 2, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0), "
                "(22, 2, 2, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        vec_t1_expr = "CAST(:vec_t1 AS json)" if is_pg else ":vec_t1"
        vec_t2_expr = "CAST(:vec_t2 AS json)" if is_pg else ":vec_t2"
        await conn.execute(
            text(
                "INSERT INTO yp_memory_projection "
                "(id, tenant_id, scope_id, item_id, revision, index_generation, search_text, embedding_json, "
                "create_time, update_time, status, is_deleted) VALUES "
                f"(101, 1, 1, 11, 1, 'g1', 't1', {vec_t1_expr}, :now, :now, 1, 0), "
                "(102, 1, 1, 12, 1, 'g1', 't1', NULL, :now, :now, 1, 0), "
                f"(201, 2, 2, 21, 1, 'g1', 't2', {vec_t2_expr}, :now, :now, 1, 0), "
                "(202, 2, 2, 22, 1, 'g1', 't2', NULL, :now, :now, 1, 0)"
            ),
            {"vec_t1": vec_t1_json, "vec_t2": vec_t2_json, "now": now},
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
    elif revision == "013":
        # 模拟曾越过旧 008/009 升至 013 的库，覆盖：
        # 1) P1-02：005 前 tenant_id=NULL 审计记录的租户 1 空间（default=auto_approve, assistant=controlled_write）
        # 2) 租户匹配审计记录的空间（default=auto_approve, assistant=controlled_write）
        # 3) 无审计记录的租户 2 空间（default=auto_approve, assistant=controlled_write）
        # 4) P1-03：004 前 create_time == update_time 且空间默认 space_admin 的单员 trigger_user（及修改后/004 后记录）
        # 5) 009 漏回填的双租户不同向量投影（embedding IS NULL 且 embedding_json 非空）
        vec_t1_json = json.dumps(list(_VEC_T1), separators=(",", ":"))
        vec_t2_json = json.dumps(list(_VEC_T2), separators=(",", ":"))
        pre004 = shanghai_datetime(_PRE_004_TS, naive=not is_pg)
        pre004_mod = shanghai_datetime(_PRE_004_MODIFIED_TS, naive=not is_pg)
        post004 = shanghai_datetime(_POST_004_PRE_008_TS, naive=not is_pg)
        post008 = shanghai_datetime(_POST_008_TS, naive=not is_pg)
        await conn.execute(
            text(
                "INSERT INTO yp_collab_space "
                "(id, tenant_id, owner_id, title, context_prompt, default_access_tier, default_approval_policy, assistant_access_tier, "
                "create_time, update_time, status, is_deleted) VALUES "
                "('sp-t1-legacy-audit', 1, 1, 'T1 Pre-005 Null Tenant Audit', '', 'auto_approve', 'space_admin', 'controlled_write', :pre004, :pre004, 1, 0), "
                "('sp-t1-tenant-audit', 1, 1, 'T1 Tenant Scoped Audit', '', 'auto_approve', 'space_admin', 'controlled_write', :pre004, :post008, 1, 0), "
                "('sp-t2-unaudited', 2, 2, 'T2 Unaudited ControlledWrite', '', 'auto_approve', 'space_admin', 'controlled_write', :pre004, :pre004, 1, 0), "
                "('sp-t2-post008', 2, 2, 'T2 Post-008 Explicit', '', 'controlled_write', 'trigger_user', 'controlled_write', :post008, :post008, 1, 0)"
            ),
            {"pre004": pre004, "post008": post008},
        )
        legacy_digest = hashlib.sha256(b"sp-t1-legacy-audit").hexdigest()
        tenant_digest = hashlib.sha256(b"sp-t1-tenant-audit").hexdigest()
        await conn.execute(
            text(
                "INSERT INTO yp_audit_event (id, tenant_id, action, actor_id, subject_hash, create_time, update_time, status, is_deleted) VALUES "
                "(1, NULL, 'space.assistant.updated', 1, :legacy_digest, :pre004, :pre004, 1, 0), "
                "(2, 1, 'space.assistant.updated', 1, :tenant_digest, :post008, :post008, 1, 0)"
            ),
            {"legacy_digest": legacy_digest, "tenant_digest": tenant_digest, "pre004": pre004, "post008": post008},
        )
        await conn.execute(
            text(
                "INSERT INTO yp_collab_space_agent "
                "(id, tenant_id, space_id, agent_id, added_by_user_id, delegated_by_user_id, approval_policy, "
                "create_time, update_time, status, is_deleted) VALUES "
                "(11, 1, 'sp-t1-legacy-audit', 101, 1, 1, 'trigger_user', :pre004, :pre004, 1, 0), "
                "(12, 1, 'sp-t1-tenant-audit', 101, 1, 1, 'trigger_user', :pre004, :pre004_mod, 1, 0), "
                "(21, 2, 'sp-t2-unaudited', 201, 2, 2, 'trigger_user', :pre004, :pre004, 1, 0), "
                "(22, 2, 'sp-t2-post008', 201, 2, 2, 'trigger_user', :post004, :post004, 1, 0)"
            ),
            {"pre004": pre004, "pre004_mod": pre004_mod, "post004": post004},
        )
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
                "INSERT INTO yp_memory_item "
                "(id, tenant_id, scope_id, kind, subject, content, state, pinned, create_time, update_time, status, is_deleted) VALUES "
                "(11, 1, 1, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0), "
                "(12, 1, 1, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0), "
                "(21, 2, 2, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0), "
                "(22, 2, 2, 'fact', 's', 'c', 'active', FALSE, :now, :now, 1, 0)"
            ),
            {"now": now},
        )
        vec_t1_emb = "CAST(:vec_t1 AS vector)" if is_pg else ":vec_t1"
        await conn.execute(
            text(
                "INSERT INTO yp_memory_projection "
                "(id, tenant_id, scope_id, item_id, revision, index_generation, search_text, embedding, embedding_json, "
                "create_time, update_time, status, is_deleted) VALUES "
                "(101, 1, 1, 11, 1, 'g1', 't1-leaked', NULL, :vec_t1, :now, :now, 1, 0), "
                f"(102, 1, 1, 12, 1, 'g1', 't1-kept', {vec_t1_emb}, :vec_t2, :now, :now, 1, 0), "
                "(201, 2, 2, 21, 1, 'g1', 't2-leaked', NULL, :vec_t2, :now, :now, 1, 0), "
                "(202, 2, 2, 22, 1, 'g1', 't2-null', NULL, NULL, :now, :now, 1, 0)"
            ),
            {"vec_t1": vec_t1_json, "vec_t2": vec_t2_json, "now": now},
        )
    else:
        raise ValueError(f"不支持的种子版本: {revision}")


async def assert_backfill_for_seed(conn: AsyncConnection, seeded_revision: str, *, is_pg: bool) -> None:
    """逐租户断言指定起始版本的数据在升级后显式配置零篡改、生效权限/审批人一致且可证明向量回填精确无损。"""
    if seeded_revision == "007":
        space_rows = (
            await conn.execute(
                text("SELECT id, tenant_id, default_access_tier, assistant_access_tier, default_approval_policy FROM yp_collab_space ORDER BY id")
            )
        ).fetchall()
        spaces = {r[0]: (int(r[1]), str(r[3]), resolve_space_access_tier(str(r[3]), space_default_tier=str(r[2]))) for r in space_rows}
        assert spaces == {
            "sp-t1-guard": (1, "controlled_write", "controlled_write"),
            "sp-t1-ro": (1, "read_only", "read_only"),
            "sp-t2-guard": (2, "controlled_write", "controlled_write"),
            "sp-t2-inh": (2, "inherit", "controlled_write"),
        }
        binding_rows = (
            await conn.execute(
                text(
                    "SELECT sa.id, sa.tenant_id, sa.approval_policy, s.default_approval_policy "
                    "FROM yp_collab_space_agent sa JOIN yp_collab_space s ON s.id = sa.space_id ORDER BY sa.id"
                )
            )
        ).fetchall()
        bindings = {int(r[0]): (int(r[1]), str(r[2]), resolve_space_approval_policy(str(r[2]), space_default_policy=str(r[3]))) for r in binding_rows}
        assert bindings == {
            1: (1, "trigger_user", "trigger_user"),
            2: (1, "agent_owner", "agent_owner"),
            3: (2, "trigger_user", "trigger_user"),
            4: (2, "inherit", "trigger_user"),
        }
        report = await conn.run_sync(inspect_unprovable_space_defaults)
        assert sorted(report.keys()) == [1, 2]
        assert report[1]["spaces"] == [
            {
                "space_id": "sp-t1-guard",
                "stored_tier": "controlled_write",
                "space_default_tier": "auto_approve",
                "effective_tier": "controlled_write",
                "effective_if_inherited": "auto_approve",
                "would_change_effective": True,
                "audit_status": "tenant_matched",
            }
        ]
        assert report[2]["spaces"] == [
            {
                "space_id": "sp-t2-guard",
                "stored_tier": "controlled_write",
                "space_default_tier": "auto_approve",
                "effective_tier": "controlled_write",
                "effective_if_inherited": "auto_approve",
                "would_change_effective": True,
                "audit_status": "none",
            }
        ]
        assert [a["binding_id"] for a in report[1]["space_agents"]] == [1]
        assert report[1]["space_agents"][0]["would_change_effective"] is True
        assert [a["binding_id"] for a in report[2]["space_agents"]] == [3]
        assert report[2]["space_agents"][0]["would_change_effective"] is True
    elif seeded_revision == "008":
        if is_pg:
            has_proj_008 = bool((await conn.execute(text("SELECT to_regclass('yp_memory_projection') IS NOT NULL"))).scalar_one())
        else:
            has_proj_008 = bool(
                (await conn.execute(text("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='yp_memory_projection'"))).scalar_one()
            )
        tbl = "yp_memory_projection" if has_proj_008 else "yp_memory_item"
        id_col = "item_id" if has_proj_008 else "id"
        if is_pg:
            rows = (
                await conn.execute(
                    text(
                        f"SELECT {id_col}, tenant_id, CASE WHEN embedding IS NULL THEN NULL ELSE vector_dims(embedding) END, "
                        f"CASE WHEN embedding IS NULL THEN NULL ELSE embedding::text END "
                        f"FROM {tbl} ORDER BY {id_col}"
                    )
                )
            ).fetchall()
            assert [(r[0], r[1], r[2]) for r in rows] == [(11, 1, 768), (12, 1, None), (21, 2, 768), (22, 2, None)]
            assert _parse_vector_text(rows[0][3]) == list(_VEC_T1)
            assert rows[1][3] is None
            assert _parse_vector_text(rows[2][3]) == list(_VEC_T2)
            assert rows[3][3] is None
            assert rows[0][3] != rows[2][3]
            if not has_proj_008:
                verified = await conn.run_sync(verified_pg_extension_indexes)
                expected = await conn.run_sync(expected_pg_extension_indexes)
                assert expected <= verified, f"PG 扩展原生索引目录校验失败，缺失或不合法: {expected - verified}"
        else:
            rows = (await conn.execute(text(f"SELECT {id_col}, tenant_id, embedding FROM {tbl} ORDER BY {id_col}"))).fetchall()
            assert [(r[0], r[1], r[2] is not None) for r in rows] == [(11, 1, True), (12, 1, False), (21, 2, True), (22, 2, False)]
            assert _parse_vector_text(rows[0][2]) == list(_VEC_T1)
            assert rows[1][2] is None
            assert _parse_vector_text(rows[2][2]) == list(_VEC_T2)
            assert rows[3][2] is None
            assert rows[0][2] != rows[2][2]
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
    elif seeded_revision == "013":
        # 验证 014：
        # 1) 空间权限与单员审批策略（含 005 前 tenant_id=NULL 审计与无审计/预 004 建群显式选择）存储值与生效值均 100% 保留
        space_rows = (await conn.execute(text("SELECT id, tenant_id, default_access_tier, assistant_access_tier FROM yp_collab_space ORDER BY id"))).fetchall()
        spaces = {str(r[0]): (int(r[1]), str(r[3]), resolve_space_access_tier(str(r[3]), space_default_tier=str(r[2]))) for r in space_rows}
        assert spaces == {
            "sp-t1-legacy-audit": (1, "controlled_write", "controlled_write"),
            "sp-t1-tenant-audit": (1, "controlled_write", "controlled_write"),
            "sp-t2-unaudited": (2, "controlled_write", "controlled_write"),
            "sp-t2-post008": (2, "controlled_write", "controlled_write"),
        }
        binding_rows = (
            await conn.execute(
                text(
                    "SELECT sa.id, sa.tenant_id, sa.approval_policy, s.default_approval_policy "
                    "FROM yp_collab_space_agent sa JOIN yp_collab_space s ON s.id = sa.space_id ORDER BY sa.id"
                )
            )
        ).fetchall()
        bindings = {int(r[0]): (int(r[1]), str(r[2]), resolve_space_approval_policy(str(r[2]), space_default_policy=str(r[3]))) for r in binding_rows}
        assert bindings == {
            11: (1, "trigger_user", "trigger_user"),
            12: (1, "trigger_user", "trigger_user"),
            21: (2, "trigger_user", "trigger_user"),
            22: (2, "trigger_user", "trigger_user"),
        }

        # 2) 按租户盘点清单准确识别 pre-005 NULL 租户审计、租户匹配审计与无审计待核查记录
        report = await conn.run_sync(inspect_unprovable_space_defaults)
        assert sorted(report.keys()) == [1, 2]
        t1_spaces = {s["space_id"]: s for s in report[1]["spaces"]}
        assert t1_spaces["sp-t1-legacy-audit"]["audit_status"] == "legacy_null_tenant_matched"
        assert t1_spaces["sp-t1-legacy-audit"]["would_change_effective"] is True
        assert t1_spaces["sp-t1-tenant-audit"]["audit_status"] == "tenant_matched"
        t2_spaces = {s["space_id"]: s for s in report[2]["spaces"]}
        assert t2_spaces["sp-t2-unaudited"]["audit_status"] == "none"
        assert t2_spaces["sp-t2-unaudited"]["would_change_effective"] is True
        assert t2_spaces["sp-t2-post008"]["would_change_effective"] is False
        assert {a["binding_id"]: a["would_change_effective"] for a in report[1]["space_agents"]} == {11: True, 12: True}
        assert {a["binding_id"]: a["would_change_effective"] for a in report[2]["space_agents"]} == {21: True, 22: False}

        # 3) 独立校验 009 漏回填向量已按租户精确补齐，且已有向量与空向量保持原样（兼容 013 降级态与 023 单表 head）
        if is_pg:
            has_proj_013 = bool((await conn.execute(text("SELECT to_regclass('yp_memory_projection') IS NOT NULL"))).scalar_one())
        else:
            has_proj_013 = bool(
                (await conn.execute(text("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='yp_memory_projection'"))).scalar_one()
            )
        if has_proj_013:
            if is_pg:
                rows = (
                    await conn.execute(
                        text(
                            "SELECT item_id, tenant_id, "
                            "CASE WHEN embedding IS NULL THEN NULL ELSE embedding::text END "
                            "FROM yp_memory_projection ORDER BY item_id"
                        )
                    )
                ).fetchall()
            else:
                rows = (await conn.execute(text("SELECT item_id, tenant_id, embedding FROM yp_memory_projection ORDER BY item_id"))).fetchall()
        else:
            if is_pg:
                rows = (
                    await conn.execute(
                        text("SELECT id, tenant_id, CASE WHEN embedding IS NULL THEN NULL ELSE embedding::text END FROM yp_memory_item ORDER BY id")
                    )
                ).fetchall()
            else:
                rows = (await conn.execute(text("SELECT id, tenant_id, embedding FROM yp_memory_item ORDER BY id"))).fetchall()
        by_id = {r[0]: (r[1], r[2]) for r in rows}
        assert by_id[11][0] == 1 and _parse_vector_text(by_id[11][1]) == list(_VEC_T1)
        assert by_id[12][0] == 1 and _parse_vector_text(by_id[12][1]) == list(_VEC_T1)
        assert by_id[21][0] == 2 and _parse_vector_text(by_id[21][1]) == list(_VEC_T2)
        assert by_id[22] == (2, None)
    else:
        raise ValueError(f"不支持的回填校验版本: {seeded_revision}")


async def exercise_direct_upgrade_to_head(
    alembic_env: dict[str, str],
    run_tx: Callable[[Callable[[AsyncConnection], Awaitable[Any]]], Awaitable[Any]],
    *,
    start_revision: str,
    is_pg: bool,
) -> None:
    """独立演练从指定起始版本（empty / 007 / 008 / 010 / 012 / 013）直达 head 的双租户升级、零漂移与回填校验。"""
    assert start_revision in SUPPORTED_START_REVISIONS, f"未注册的迁移起点: {start_revision}"
    if start_revision == "empty":
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
        return

    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", start_revision)
    await run_tx(lambda conn: seed_multitenant_at_revision(conn, start_revision, is_pg=is_pg))
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
    await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
    await run_tx(lambda conn: assert_backfill_for_seed(conn, start_revision, is_pg=is_pg))

    # 对 013 -> 014 前向修复额外验证降级往返与幂等重跑（且 013 降级态下权限/审批仍未受损）
    if start_revision == "013":
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "downgrade", "013")
        await run_tx(lambda conn: assert_backfill_for_seed(conn, "013", is_pg=is_pg))
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "upgrade", "head")
        await asyncio.to_thread(run_alembic_cmd, alembic_env, "check")
        await run_tx(lambda conn: assert_backfill_for_seed(conn, "013", is_pg=is_pg))
