# -*- coding: utf-8 -*-
"""Alembic 迁移共享辅助：PostgreSQL 原生扩展索引目录校验与不可证明空间配置逐租户核查。"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import logging
import re
from typing import Any

import sqlalchemy as sa

from app.core.enums.space import resolve_space_access_tier, resolve_space_approval_policy

_LOG = logging.getLogger("alembic.runtime.migration")
_WS_RE = re.compile(r"\s+")


@dataclass(frozen=True, slots=True)
class PgNativeIndexSpec:
    """PostgreSQL 扩展原生 SQL 索引的完整目录签名（缺一不可，杜绝同名异构索引漏检）。"""

    table_name: str
    index_name: str
    access_method: str
    key_expr: str
    opclass_name: str
    predicate: str | None = None
    optional_pg_type: str | None = None


PG_EXTENSION_INDEX_SPECS: tuple[PgNativeIndexSpec, ...] = (
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_trgm",
        access_method="gin",
        key_expr="search_text",
        opclass_name="gin_trgm_ops",
        predicate=None,
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_768",
        access_method="hnsw",
        key_expr="(embedding::vector(768))",
        opclass_name="vector_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 768))",
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_1024",
        access_method="hnsw",
        key_expr="(embedding::vector(1024))",
        opclass_name="vector_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 1024))",
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_1536",
        access_method="hnsw",
        key_expr="(embedding::vector(1536))",
        opclass_name="vector_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 1536))",
    ),
    PgNativeIndexSpec(
        table_name="loom_memory_item",
        index_name="ix_loom_memory_item_hnsw_3072",
        access_method="hnsw",
        key_expr="(embedding::halfvec(3072))",
        opclass_name="halfvec_cosine_ops",
        predicate="(((state)::text = 'active'::text) AND (is_deleted = 0) AND (vector_dims(embedding) = 3072))",
        optional_pg_type="halfvec",
    ),
)

_PG_EXTENSION_SPEC_BY_KEY: dict[tuple[str, str], PgNativeIndexSpec] = {(spec.table_name, spec.index_name): spec for spec in PG_EXTENSION_INDEX_SPECS}


def _norm_pg_expr(expr: str | None) -> str | None:
    if expr is None:
        return None
    return _WS_RE.sub(" ", expr.strip()).lower()


def enable_pg_bypass_rls(bind: sa.Connection) -> None:
    """在 PostgreSQL 当前迁移事务内启用事务级 app.bypass_rls='on'。"""
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))


def verified_pg_extension_indexes(bind: sa.Connection) -> frozenset[tuple[str, str]]:
    """仅在 PostgreSQL 上核对系统目录，返回同时满足访问方法、表达式、操作符类、谓词与有效性的原生扩展索引集合。"""
    if bind.dialect.name != "postgresql":
        return frozenset()

    index_names = [spec.index_name for spec in PG_EXTENSION_INDEX_SPECS]
    rows = (
        bind.execute(
            sa.text(
                "SELECT "
                "  t.relname AS table_name, "
                "  i.relname AS index_name, "
                "  am.amname AS access_method, "
                "  idx.indisvalid AS is_valid, "
                "  idx.indisunique AS is_unique, "
                "  idx.indnatts AS key_count, "
                "  pg_get_indexdef(idx.indexrelid, 1, true) AS key_expr, "
                "  opc.opcname AS opclass_name, "
                "  pg_get_expr(idx.indpred, idx.indrelid) AS predicate "
                "FROM pg_index idx "
                "JOIN pg_class i ON i.oid = idx.indexrelid "
                "JOIN pg_class t ON t.oid = idx.indrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace "
                "JOIN pg_am am ON am.oid = i.relam "
                "LEFT JOIN pg_opclass opc ON opc.oid = idx.indclass[0] "
                "WHERE n.nspname = current_schema() "
                "  AND t.relname = 'loom_memory_item' "
                "  AND i.relname = ANY(:names)"
            ),
            {"names": index_names},
        )
        .mappings()
        .all()
    )

    verified: set[tuple[str, str]] = set()
    for row in rows:
        key = (str(row["table_name"]), str(row["index_name"]))
        spec = _PG_EXTENSION_SPEC_BY_KEY.get(key)
        if spec is None:
            continue
        if (
            row["is_valid"] is True
            and row["is_unique"] is False
            and int(row["key_count"]) == 1
            and str(row["access_method"]) == spec.access_method
            and _norm_pg_expr(row["key_expr"]) == _norm_pg_expr(spec.key_expr)
            and str(row["opclass_name"] or "") == spec.opclass_name
            and _norm_pg_expr(row["predicate"]) == _norm_pg_expr(spec.predicate)
        ):
            verified.add(key)
    return frozenset(verified)


def expected_pg_extension_indexes(bind: sa.Connection) -> frozenset[tuple[str, str]]:
    """返回当前 PostgreSQL 实例应存在的全部原生扩展索引集合（按表存在性与 halfvec 可用性判定）。"""
    if bind.dialect.name != "postgresql":
        return frozenset()
    has_table = bind.execute(sa.text("SELECT to_regclass('loom_memory_item') IS NOT NULL")).scalar_one()
    if not has_table:
        return frozenset()
    expected: set[tuple[str, str]] = set()
    for spec in PG_EXTENSION_INDEX_SPECS:
        if spec.optional_pg_type is not None:
            has_type = bind.execute(sa.text("SELECT to_regtype(:tname) IS NOT NULL"), {"tname": spec.optional_pg_type}).scalar_one()
            if not has_type:
                continue
        expected.add((spec.table_name, spec.index_name))
    return frozenset(expected)


def missing_pg_extension_indexes(bind: sa.Connection) -> list[PgNativeIndexSpec]:
    """返回当前 PostgreSQL 实例缺失或目录签名不合法的原生扩展索引定义列表（供 alembic check 拦截）。"""
    missing_keys = sorted(expected_pg_extension_indexes(bind) - verified_pg_extension_indexes(bind))
    return [_PG_EXTENSION_SPEC_BY_KEY[key] for key in missing_keys]


def inspect_unprovable_space_defaults(bind: sa.Connection) -> dict[int, dict[str, list[dict[str, Any]]]]:
    """按租户盘点不可自动覆写的空间群助手 controlled_write 与单员 trigger_user 配置清单（零数据修改）。"""
    enable_pg_bypass_rls(bind)

    space_rows = bind.execute(
        sa.text(
            "SELECT id, tenant_id, default_access_tier, assistant_access_tier "
            "FROM loom_collab_space "
            "WHERE assistant_access_tier = 'controlled_write' AND is_deleted = 0 "
            "ORDER BY tenant_id, id"
        )
    ).fetchall()

    audited_tenant_keys: set[tuple[int, str]] = set()
    audited_legacy_null_hashes: set[str] = set()
    if space_rows:
        audit_rows = bind.execute(
            sa.text("SELECT tenant_id, subject_hash FROM loom_audit_event WHERE action = 'space.assistant.updated' AND subject_hash IS NOT NULL")
        ).fetchall()
        for audit_tenant_id, subject_hash in audit_rows:
            digest = str(subject_hash)
            if audit_tenant_id is None:
                audited_legacy_null_hashes.add(digest)
            else:
                audited_tenant_keys.add((int(audit_tenant_id), digest))

    agent_rows = bind.execute(
        sa.text(
            "SELECT sa.id, sa.tenant_id, sa.space_id, sa.agent_id, sa.approval_policy, s.default_approval_policy "
            "FROM loom_collab_space_agent sa "
            "JOIN loom_collab_space s ON s.id = sa.space_id "
            "WHERE sa.approval_policy = 'trigger_user' AND sa.is_deleted = 0 "
            "ORDER BY sa.tenant_id, sa.id"
        )
    ).fetchall()

    report: dict[int, dict[str, list[dict[str, Any]]]] = {}

    for space_id, tenant_id, default_tier, stored_tier in space_rows:
        tid = int(tenant_id)
        digest = hashlib.sha256(str(space_id).encode()).hexdigest()
        if (tid, digest) in audited_tenant_keys:
            audit_status = "tenant_matched"
        elif tid == 1 and digest in audited_legacy_null_hashes:
            audit_status = "legacy_null_tenant_matched"
        else:
            audit_status = "none"

        effective_current = resolve_space_access_tier(stored_tier, space_default_tier=default_tier)
        effective_if_inherited = resolve_space_access_tier("inherit", space_default_tier=default_tier)
        bucket = report.setdefault(tid, {"spaces": [], "space_agents": []})
        bucket["spaces"].append(
            {
                "space_id": str(space_id),
                "stored_tier": str(stored_tier),
                "space_default_tier": str(default_tier),
                "effective_tier": effective_current,
                "effective_if_inherited": effective_if_inherited,
                "would_change_effective": effective_current != effective_if_inherited,
                "audit_status": audit_status,
            }
        )

    for binding_id, tenant_id, space_id, agent_id, stored_policy, default_policy in agent_rows:
        tid = int(tenant_id)
        effective_current = resolve_space_approval_policy(stored_policy, space_default_policy=default_policy)
        effective_if_inherited = resolve_space_approval_policy("inherit", space_default_policy=default_policy)
        bucket = report.setdefault(tid, {"spaces": [], "space_agents": []})
        bucket["space_agents"].append(
            {
                "binding_id": int(binding_id),
                "space_id": str(space_id),
                "agent_id": int(agent_id),
                "stored_policy": str(stored_policy),
                "space_default_policy": str(default_policy),
                "effective_policy": effective_current,
                "effective_if_inherited": effective_if_inherited,
                "would_change_effective": effective_current != effective_if_inherited,
            }
        )

    return report


def log_unprovable_space_defaults_report(bind: sa.Connection, *, revision: str) -> dict[int, dict[str, list[dict[str, Any]]]]:
    """按租户输出保留原值的待人工核查清单，避免静默放宽权限或变更审批人。"""
    report = inspect_unprovable_space_defaults(bind)
    for tenant_id, items in sorted(report.items()):
        spaces = items["spaces"]
        agents = items["space_agents"]
        _LOG.warning(
            "[migration-%s] tenant_id=%d 保留 %d 条群助手 controlled_write（%d 条切 inherit 会改变生效权限）与 "
            "%d 条单员 trigger_user（%d 条切 inherit 会改变生效审批人）供人工核查: space_ids=%s agent_binding_ids=%s",
            revision,
            tenant_id,
            len(spaces),
            sum(1 for s in spaces if s["would_change_effective"]),
            len(agents),
            sum(1 for a in agents if a["would_change_effective"]),
            [s["space_id"] for s in spaces],
            [a["binding_id"] for a in agents],
        )
    return report
