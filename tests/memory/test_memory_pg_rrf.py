# -*- coding: utf-8 -*-
"""真 PostgreSQL（pgvector/pgvector:pg16）单表 loom_memory_item SQL CTE 双路 RRF、范围与租户过滤、SKIP LOCKED 领取实测。

需设置 LOOM_MEMORY_PG_URL（如 postgresql+asyncpg://postgres:pw@127.0.0.1:55731/ypmem）指向临时库，否则跳过。
"""

from __future__ import annotations

import os

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemorySourceType
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.base import Base
from app.models.memory import MemoryItem, MemoryScope
from app.services.memory.index_pg import RRF_K, MemoryIndexDeps, PgHybridMemoryIndex
from app.services.memory.jobs import drain_memory_jobs
from app.services.memory.policy import write_memory
from app.services.memory.protocols import MemoryRuntimeSettings, ScopedSearchQuery
from app.services.memory.recall import recall_in_scopes
from app.services.memory.store_pg import (
    EvidenceRef,
    MemoryDeps,
    MemoryWriteCommand,
    ScopeKey,
    encode_embedding,
    get_or_create_scope,
)
from tests.memory.support import StubEmbedder, StubResolver, item_of

PG_URL = os.environ.get("LOOM_MEMORY_PG_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="未配置 LOOM_MEMORY_PG_URL 临时 PostgreSQL")

TABLES = [Base.metadata.tables[name] for name in ("loom_memory_scope", "loom_memory_item", "loom_memory_evidence", "loom_memory_job")]
DIM = 7


def _vec(*hot: int) -> tuple[float, ...]:
    return tuple(1.0 if i in hot else 0.0 for i in range(DIM - 1)) + (0.1,)


@pytest.fixture
async def pg_sessions():
    engine = create_async_engine(str(PG_URL))
    async with engine.begin() as conn:
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        await conn.run_sync(lambda c: MemoryScope.metadata.drop_all(c, tables=TABLES))
        await conn.run_sync(lambda c: MemoryScope.metadata.create_all(c, tables=TABLES))
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        async with engine.begin() as conn:
            await conn.run_sync(lambda c: MemoryScope.metadata.drop_all(c, tables=TABLES))
        await engine.dispose()


def _item(
    item_id: int,
    text_: str,
    vec: tuple[float, ...] | None,
    *,
    scope_id: int = 10,
    tenant_id: int = 1,
    revision: int = 1,
    state: str = "active",
) -> MemoryItem:
    return MemoryItem(
        id=item_id,
        tenant_id=tenant_id,
        scope_id=scope_id,
        kind="fact",
        subject="测试",
        content=text_,
        search_text=text_,
        revision=revision,
        state=state,
        origin=MemoryItemOrigin.MANUAL.value,
        embedding=encode_embedding(vec) if vec is not None else None,
        embedding_key=f"stub:d{DIM}" if vec is not None else None,
        embedding_dim=DIM if vec is not None else None,
        embedding_revision=revision if vec is not None else None,
    )


def _replace_text(query: ScopedSearchQuery, new_text: str) -> ScopedSearchQuery:
    return ScopedSearchQuery(
        tenant_id=query.tenant_id,
        scope_ids=query.scope_ids,
        text=new_text,
        index_generation=query.index_generation,
        limit=query.limit,
        query_embedding=query.query_embedding,
        embedding_key=query.embedding_key,
    )


@pytest.mark.anyio
async def test_pg_sql_cte_dual_route_rrf_scope_tenant_and_no_scan_cap(pg_sessions, monkeypatch: pytest.MonkeyPatch) -> None:
    index = PgHybridMemoryIndex(MemoryIndexDeps(sessions=pg_sessions))
    with system_cross_tenant_scope("seed_pg_rrf"):
        async with pg_sessions.begin() as db:
            db.add_all(
                [
                    _item(1, "华东一期验收日期定在周五", _vec(0, 4)),
                    _item(2, "华南一期验收日期定在周三", _vec(0, 5)),
                    _item(3, "华东一期合同按含税金额统计", _vec(3, 4)),
                    _item(4, "默认周报先列风险", _vec(1, 2)),
                    _item(5, "华东一期验收日期定在周五（他人范围）", _vec(0, 4), scope_id=11),
                    _item(6, "华东一期验收日期定在周五（他租户）", _vec(0, 4), tenant_id=2),
                    _item(7, "华东一期验收日期定在周五（已遗忘）", _vec(0, 4), state="forgotten"),
                ]
            )
    assert await index.available_extensions(1) == frozenset({"pg_trgm", "vector"})
    query = ScopedSearchQuery(
        tenant_id=1, scope_ids=(10,), text="华东一期哪天验收", index_generation="g1", limit=5, query_embedding=_vec(0, 4), embedding_key=f"stub:d{DIM}"
    )
    hits = await index.search(query)
    assert hits[0].item_id == 1 and {h.item_id for h in hits} <= {1, 2, 3, 4}
    assert abs(hits[0].fused_score - 2.0 / (RRF_K + 1)) < 1e-9
    assert hits[0].lexical_score > 0 and hits[0].semantic_score > 0.99
    assert all(h.scope_id == 10 for h in hits)

    semantic_only = await index.search(_replace_text(query, "完全无关的词"))
    assert semantic_only[0].item_id == 1 and semantic_only[0].lexical_score == 0.0

    with tenant_scope(1):
        async with pg_sessions.begin() as db:
            await db.execute(
                text(
                    "INSERT INTO loom_memory_item "
                    "(id, tenant_id, scope_id, kind, subject, content, search_text, revision, state, pinned, origin, "
                    "create_time, update_time, is_deleted, status) "
                    "SELECT 100000 + g, 1, 10, 'fact', '填充', '填充记录 ' || g, '填充记录 ' || g, 1, 'active', false, 'manual', now(), now(), 0, 1 "
                    "FROM generate_series(1, 25000) AS g"
                )
            )
            db.add(_item(999999, "蓝桥付款条件预付三成", None))
    deep = await index.search(ScopedSearchQuery(tenant_id=1, scope_ids=(10,), text="蓝桥预付", index_generation="g1", limit=3))
    assert deep and deep[0].item_id == 999999

    orig_available_extensions = index.available_extensions

    async def _without_vector(_tenant_id: int) -> frozenset[str]:
        index._has_halfvec = False
        return frozenset({"pg_trgm"})

    monkeypatch.setattr(index, "available_extensions", _without_vector)
    lexical_only = await index.search(query)
    assert lexical_only[0].item_id == 1 and lexical_only[0].semantic_score == 0.0
    monkeypatch.setattr(index, "available_extensions", orig_available_extensions)
    index.reset_capabilities()
    assert await index.available_extensions(1) == frozenset({"pg_trgm", "vector"})


@pytest.mark.anyio
async def test_pg_end_to_end_write_skip_locked_index_job_and_verified_recall(pg_sessions) -> None:
    deps = MemoryDeps(
        sessions=pg_sessions,
        index=PgHybridMemoryIndex(MemoryIndexDeps(sessions=pg_sessions)),
        model_resolver=StubResolver(embedder=StubEmbedder()),
        settings=MemoryRuntimeSettings(query_timeout_seconds=10.0),
    )
    with tenant_scope(1):
        async with pg_sessions.begin() as db:
            scope = await get_or_create_scope(db, 1, ScopeKey.personal(2), owner_user_id=2)
            ids = []
            for content in ("华东一期周五验收", "周报先列风险", "华南一期周三验收"):
                result = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="fact", subject="项目", content=content),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=2,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "user:2"),),
                    generation="g1",
                    forced_state=MemoryItemState.ACTIVE,
                )
                ids.append(int(item_of(result).id))
    assert await drain_memory_jobs(deps) == 3
    result, by_item = await recall_in_scopes(deps, 1, {int(scope.id): scope}, "华东验收", budget_tokens=500)
    assert result.semantic_enabled and result.items[0].item_id == ids[0]
    assert by_item[ids[0]].semantic_score > 0 and by_item[ids[0]].lexical_score > 0
