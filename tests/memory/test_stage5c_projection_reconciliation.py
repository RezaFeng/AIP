# -*- coding: utf-8 -*-
"""单表 yp_memory_item 强一致词法写入、异步向量回填与旧版本拒绝、遗忘清空与 023 迁移幂等验证。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
import importlib.util
from pathlib import Path

from alembic.migration import MigrationContext
from alembic.operations import Operations
import pytest
import sqlalchemy as sa
from sqlalchemy import event, select, update

from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemoryJobState, MemoryReviewDecision, MemorySourceType
from app.core.tenant import tenant_scope
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.schemas.memory import MemoryForgetIn, MemoryReviewIn, MemoryReviseIn
from app.services.memory.jobs import claim_memory_index_job, execute_memory_index_job
from app.services.memory.policy import write_memory
from app.services.memory.protocols import EmbeddingBatch, ScopedSearchQuery, ScoredMemoryCandidate
from app.services.memory.recall import RecallCoordinator
from app.services.memory.service import (
    MemoryActor,
    forget_memory_item,
    review_memory_proposal,
    revise_memory_item,
)
from app.services.memory.store_pg import (
    EvidenceRef,
    MemoryDeps,
    MemoryWriteCommand,
    ScopeKey,
    get_or_create_scope,
    invalidate_memory_sources,
    normalize_dedupe_key,
)
from tests.memory.support import OWNER, memory_test_env

REPO_ROOT = Path(__file__).resolve().parents[2]
ACTOR = MemoryActor(tenant_id=1, user_id=OWNER)


@dataclass
class SwitchableEmbedder:
    """支持动态切换 embedding_key 与并发钩子的可控向量模型桩。"""

    embedding_key: str
    on_embed: Callable[[Sequence[str]], Awaitable[None]] | None = None
    calls: int = 0

    async def embed(self, texts: Sequence[str], *, input_type: str) -> EmbeddingBatch:
        del input_type
        self.calls += 1
        if self.on_embed is not None:
            await self.on_embed(texts)
        val = 1.0 if self.embedding_key.endswith("A") else 2.0
        return EmbeddingBatch(
            vectors=tuple((val, 0.5, 0.25) for _ in texts),
            embedding_key=self.embedding_key,
        )


def test_normalize_dedupe_key_uses_full_digest_without_naive_truncation() -> None:
    prefix = "extract:scope:" + ("a" * 200)
    k1 = normalize_dedupe_key(prefix + ":tail-1")
    k2 = normalize_dedupe_key(prefix + ":tail-2")
    assert len(k1) <= 191 and len(k2) <= 191
    assert k1 != k2
    assert normalize_dedupe_key("short-key") == "short-key"


@pytest.mark.anyio
async def test_single_table_lexical_sync_on_write_revise_review_and_clear_on_forget(tmp_path: Path) -> None:
    """写入/修订/确认同事务同步维护 search_text（零后台任务即可词法召回）；遗忘/驳回立即清空 search_text 与向量。"""
    embedder = SwitchableEmbedder(embedding_key="model-A")
    async with memory_test_env(tmp_path) as m:
        m.resolver.embedder = embedder

        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope = await get_or_create_scope(db, 1, ScopeKey.personal(OWNER), owner_user_id=OWNER)
                res = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="fact", subject="验收标准", content="上线前必须执行回归验证"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=[EvidenceRef(MemorySourceType.MANUAL.value, "ev-sync-1")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.ACTIVE,
                )
                assert res.item is not None
                item_id = int(res.item.id)
                scope_id = int(scope.id)

        # 未跑任何后台任务前，词法检索已 100% 强一致命中
        rec_now, _ = await RecallCoordinator(m.deps).recall_in_scopes(1, {scope_id: scope}, "回归验证", budget_tokens=500)
        assert [i.item_id for i in rec_now.items] == [item_id]

        # 后台回填向量
        claim = await claim_memory_index_job(m.deps, "worker-vec")
        assert claim is not None
        await execute_memory_index_job(m.deps, claim, "worker-vec")
        with tenant_scope(1):
            async with m.sessions() as db:
                row = await db.get(MemoryItem, item_id)
                assert row is not None
                assert row.embedding is not None and row.embedding_key == "model-A" and row.embedding_dim == 3 and row.embedding_revision == 1

        # 修订文本 -> search_text 立即切换，旧向量被清空
        with tenant_scope(1):
            async with m.sessions() as db:
                revised = await revise_memory_item(db, ACTOR, item_id, 1, MemoryReviseIn(content="上线前必须完成灰度演练"))
                assert revised.revision == 2
        with tenant_scope(1):
            async with m.sessions() as db:
                row = await db.get(MemoryItem, item_id)
                assert row is not None
                assert "灰度演练" in row.search_text and "回归验证" not in row.search_text
                assert row.embedding is None and row.embedding_key is None and row.embedding_dim is None and row.embedding_revision is None

        # 仅改置顶 -> search_text 与已有向量保留且 embedding_revision 随版本递增
        claim2 = await claim_memory_index_job(m.deps, "worker-vec")
        assert claim2 is not None
        await execute_memory_index_job(m.deps, claim2, "worker-vec")
        with tenant_scope(1):
            async with m.sessions() as db:
                pinned = await revise_memory_item(db, ACTOR, item_id, 2, MemoryReviseIn(pinned=True))
                assert pinned.revision == 3
        with tenant_scope(1):
            async with m.sessions() as db:
                row = await db.get(MemoryItem, item_id)
                assert row is not None and row.embedding is not None and row.embedding_revision == 3

        # 遗忘 -> 同事务立即清空 search_text 与全部向量列，词法召回立即返回空
        with tenant_scope(1):
            async with m.sessions() as db:
                await forget_memory_item(db, ACTOR, item_id, 3, MemoryForgetIn(note="过期"))
        with tenant_scope(1):
            async with m.sessions() as db:
                row = await db.get(MemoryItem, item_id)
                assert row is not None and row.state == MemoryItemState.FORGOTTEN.value
                assert row.search_text == ""
                assert row.embedding is None and row.embedding_key is None and row.embedding_dim is None and row.embedding_revision is None
        rec_after, _ = await RecallCoordinator(m.deps).recall_in_scopes(1, {scope_id: scope}, "灰度演练", budget_tokens=500)
        assert rec_after.items == ()

        # 待审建议审核通过 -> 同事务写入 search_text；驳回 -> 清空 search_text
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope_row = await get_or_create_scope(db, 1, ScopeKey.personal(OWNER), owner_user_id=OWNER)
                p_ok = await write_memory(
                    db,
                    scope_row,
                    MemoryWriteCommand(kind="fact", subject="审核通过", content="合同按含税结算"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=[EvidenceRef(MemorySourceType.MANUAL.value, "ev-p-ok")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.PENDING_REVIEW,
                )
                p_rej = await write_memory(
                    db,
                    scope_row,
                    MemoryWriteCommand(kind="fact", subject="审核驳回", content="临时口头约定"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=[EvidenceRef(MemorySourceType.MANUAL.value, "ev-p-rej")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.PENDING_REVIEW,
                )
                assert p_ok.item is not None and p_rej.item is not None
                assert p_ok.item.search_text == "" and p_rej.item.search_text == ""
                p_ok_id, p_rej_id = int(p_ok.item.id), int(p_rej.item.id)
        with tenant_scope(1):
            async with m.sessions() as db:
                await review_memory_proposal(db, ACTOR, p_ok_id, 1, MemoryReviewIn(decision=MemoryReviewDecision.APPROVE))
            async with m.sessions() as db:
                await review_memory_proposal(db, ACTOR, p_rej_id, 1, MemoryReviewIn(decision=MemoryReviewDecision.REJECT))
            async with m.sessions() as db:
                ok_row = await db.get(MemoryItem, p_ok_id)
                rej_row = await db.get(MemoryItem, p_rej_id)
                assert ok_row is not None and "含税结算" in ok_row.search_text
                assert rej_row is not None and rej_row.search_text == ""


@pytest.mark.anyio
async def test_concurrent_delete_stale_revision_and_source_withdrawal_rejected(tmp_path: Path) -> None:
    """向量计算期间若条目被遗忘、版本推进或来源撤回，条件 UPDATE 必须原子拒绝过期向量。"""
    async with memory_test_env(tmp_path) as m:
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope = await get_or_create_scope(db, 1, ScopeKey.personal(OWNER), owner_user_id=OWNER)
                r_del = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="fact", subject="将被遗忘", content="并发删除测试条目"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=[EvidenceRef(MemorySourceType.MANUAL.value, "ev-del-1")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.ACTIVE,
                )
                r_rev = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="fact", subject="版本推进", content="版本 1 内容"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=[EvidenceRef(MemorySourceType.MANUAL.value, "ev-rev-1")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.ACTIVE,
                )
                r_src = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="fact", subject="来源撤回", content="来源将被撤回"),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=[EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "msg-withdraw-1")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.ACTIVE,
                )
                assert r_del.item is not None and r_rev.item is not None and r_src.item is not None
                del_id, rev_id, src_id = int(r_del.item.id), int(r_rev.item.id), int(r_src.item.id)

        mutated = {"done": False}

        async def _mutate_mid_embed(_texts: Sequence[str]) -> None:
            if mutated["done"]:
                return
            mutated["done"] = True
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    await db.execute(
                        update(MemoryItem)
                        .where(MemoryItem.tenant_id == 1, MemoryItem.id == del_id)
                        .values(state=MemoryItemState.FORGOTTEN.value, content="", search_text="")
                    )
                    await db.execute(
                        update(MemoryItem)
                        .where(MemoryItem.tenant_id == 1, MemoryItem.id == rev_id)
                        .values(revision=2, content="版本 2 新内容", search_text="版本推进\n版本 2 新内容")
                    )
                    await invalidate_memory_sources(
                        db, tenant_id=1, source_type=MemorySourceType.RUN_MESSAGE.value, source_ids=["msg-withdraw-1"]
                    )

        m.resolver.embedder = SwitchableEmbedder(embedding_key="model-A", on_embed=_mutate_mid_embed)

        claim = await claim_memory_index_job(m.deps, "worker-single")
        assert claim is not None
        await execute_memory_index_job(m.deps, claim, "worker-single")

        with tenant_scope(1):
            async with m.sessions() as db:
                rows = list((await db.scalars(select(MemoryItem).where(MemoryItem.id.in_([del_id, rev_id, src_id])))).all())
                assert all(r.embedding is None and r.embedding_key is None and r.embedding_revision is None for r in rows)
                skipped_reasons = set(
                    (
                        await db.scalars(
                            select(MemoryJob.last_error).where(
                                MemoryJob.tenant_id == 1,
                                MemoryJob.item_id.in_([del_id, rev_id, src_id]),
                                MemoryJob.state == MemoryJobState.SKIPPED.value,
                            )
                        )
                    ).all()
                )
                assert "source_unavailable" in skipped_reasons
                assert "revision_superseded" in skipped_reasons


@pytest.mark.anyio
async def test_online_recall_constant_sql_and_index_outage_fallback(tmp_path: Path) -> None:
    """在线召回 SQL 次数不随条目数线性增长；检索插件故障时保留常驻条目。"""
    embedder = SwitchableEmbedder(embedding_key="model-A")
    async with memory_test_env(tmp_path) as m:
        m.resolver.embedder = embedder

        async def _seed_scope(tenant_id: int, scope_owner: int, count: int, prefix: str) -> MemoryScope:
            with tenant_scope(tenant_id):
                async with m.sessions.begin() as db:
                    scope = await get_or_create_scope(db, tenant_id, ScopeKey.personal(scope_owner), owner_user_id=scope_owner)
                    for idx in range(count):
                        item = MemoryItem(
                            tenant_id=tenant_id,
                            scope_id=int(scope.id),
                            kind="fact",
                            subject=f"{prefix}-subj-{idx}",
                            content=f"{prefix}-content-{idx}",
                            search_text=f"{prefix}-subj-{idx}\n{prefix}-content-{idx}",
                            state=MemoryItemState.ACTIVE.value,
                            revision=1,
                            pinned=(idx == 0),
                            origin=MemoryItemOrigin.MANUAL.value,
                        )
                        db.add(item)
                        await db.flush()
                        db.add(
                            MemoryEvidence(
                                tenant_id=tenant_id,
                                scope_id=int(scope.id),
                                item_id=int(item.id),
                                item_revision=1,
                                source_type=MemorySourceType.MANUAL.value,
                                source_id=f"{prefix}-ev-{idx}",
                            )
                        )
                    return scope

        small_scope = await _seed_scope(1, OWNER, 4, "small")
        large_scope = await _seed_scope(1, 3, 60, "large")
        t2_scope = await _seed_scope(2, OWNER, 2, "tenant2")

        sql_counts: list[int] = []
        sync_engine = m.sessions.kw["bind"].sync_engine

        def _count_sql(*_args) -> None:
            if sql_counts:
                sql_counts[-1] += 1

        event.listen(sync_engine, "before_cursor_execute", _count_sql)
        try:
            coord = RecallCoordinator(m.deps)
            sql_counts.append(0)
            await coord.recall_in_scopes(1, {int(small_scope.id): small_scope}, "small", budget_tokens=500)
            small_sql = sql_counts[-1]

            sql_counts.append(0)
            await coord.recall_in_scopes(1, {int(large_scope.id): large_scope}, "large", budget_tokens=500)
            large_sql = sql_counts[-1]
        finally:
            event.remove(sync_engine, "before_cursor_execute", _count_sql)

        assert large_sql <= small_sql + 3

        class _BrokenIndex:
            name = "broken"

            def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
                return f"{subject}\n{content}\n{applies_when or ''}"

            async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
                del query
                raise RuntimeError("index unavailable")

        broken_deps = MemoryDeps(
            sessions=m.deps.sessions,
            index=_BrokenIndex(),
            model_resolver=m.deps.model_resolver,
            settings=m.deps.settings,
        )
        res_outage, _ = await RecallCoordinator(broken_deps).recall_in_scopes(
            2,
            {int(t2_scope.id): t2_scope},
            "tenant2",
            budget_tokens=500,
        )
        assert [i.subject for i in res_outage.items] == ["tenant2-subj-0"]
        assert res_outage.items[0].pinned is True


def test_migration_023_sqlite_idempotent_upgrade_backfill_and_downgrade(tmp_path: Path) -> None:
    """验证 023 在 SQLite MigrationContext 上支持幂等 upgrade/backfill/downgrade 往返。"""
    mig_path = REPO_ROOT / "migrations" / "versions" / "023_merge_memory_projection_into_item.py"
    spec = importlib.util.spec_from_file_location("mig_023", mig_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "023" and mod.down_revision == "022"

    engine = sa.create_engine(f"sqlite:///{tmp_path / 'mig023.db'}")
    with engine.begin() as conn:
        conn.execute(
            sa.text(
                "CREATE TABLE yp_memory_item ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "tenant_id INTEGER NOT NULL, "
                "scope_id INTEGER NOT NULL, "
                "kind VARCHAR(16) NOT NULL, "
                "subject VARCHAR(255) NOT NULL, "
                "content TEXT NOT NULL, "
                "applies_when VARCHAR(512), "
                "revision INTEGER NOT NULL, "
                "state VARCHAR(24) NOT NULL, "
                "create_time DATETIME NOT NULL, "
                "update_time DATETIME NOT NULL, "
                "is_deleted BIGINT DEFAULT 0, "
                "status BIGINT DEFAULT 1)"
            )
        )
        conn.execute(
            sa.text(
                "CREATE TABLE yp_memory_projection ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "tenant_id INTEGER NOT NULL, "
                "scope_id INTEGER NOT NULL, "
                "item_id INTEGER NOT NULL, "
                "revision INTEGER NOT NULL, "
                "index_generation VARCHAR(64) NOT NULL, "
                "search_text TEXT NOT NULL, "
                "embedding TEXT, "
                "embedding_json TEXT, "
                "embedding_key VARCHAR(64), "
                "embedding_dim INTEGER, "
                "create_time DATETIME NOT NULL, "
                "update_time DATETIME NOT NULL, "
                "is_deleted BIGINT DEFAULT 0, "
                "status BIGINT DEFAULT 1)"
            )
        )
        conn.execute(
            sa.text(
                "INSERT INTO yp_memory_item "
                "(id, tenant_id, scope_id, kind, subject, content, applies_when, revision, state, create_time, update_time) VALUES "
                "(1, 1, 10, 'fact', '主题一', '正文一', '适用一', 2, 'active', '2026-12-20 00:00:00', '2026-12-20 00:00:00'), "
                "(2, 1, 10, 'fact', '主题二', '正文二', NULL, 1, 'active', '2026-12-20 00:00:00', '2026-12-20 00:00:00'), "
                "(3, 1, 10, 'fact', '主题三', '', NULL, 2, 'forgotten', '2026-12-20 00:00:00', '2026-12-20 00:00:00')"
            )
        )
        # item 1 有两条投影，应取 revision=2 最新一条；embedding 为空时回退 embedding_json
        conn.execute(
            sa.text(
                "INSERT INTO yp_memory_projection "
                "(tenant_id, scope_id, item_id, revision, index_generation, search_text, embedding, embedding_json, "
                "embedding_key, embedding_dim, create_time, update_time) VALUES "
                "(1, 10, 1, 1, 'g1', '旧文本', '[0.1,0.2]', '[0.1,0.2]', 'old:d2', 2, '2026-12-20 00:00:00', '2026-12-20 00:00:00'), "
                "(1, 10, 1, 2, 'g1', '新投影文本', NULL, '[0.3,0.4]', 'new:d2', 2, '2026-12-20 00:00:00', '2026-12-20 00:00:00'), "
                "(1, 10, 3, 1, 'g1', '遗忘残留', '[0.5,0.6]', '[0.5,0.6]', 'old:d2', 2, '2026-12-20 00:00:00', '2026-12-20 00:00:00')"
            )
        )
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mod.upgrade()
            mod.upgrade()  # 幂等重跑

        tables = set(sa.inspect(conn).get_table_names())
        assert "yp_memory_projection" not in tables
        cols = {row[1] for row in conn.execute(sa.text("PRAGMA table_info(yp_memory_item)")).all()}
        assert {"search_text", "embedding", "embedding_key", "embedding_dim", "embedding_revision"} <= cols
        assert "embedding_json" not in cols

        rows = {
            int(r[0]): r[1:]
            for r in conn.execute(
                sa.text("SELECT id, search_text, embedding, embedding_key, embedding_dim, embedding_revision FROM yp_memory_item ORDER BY id")
            ).all()
        }
        assert rows[1] == ("新投影文本", "[0.3,0.4]", "new:d2", 2, 2)
        assert rows[2] == ("主题二\n正文二", None, None, None, None)
        assert rows[3] == ("", None, None, None, None)

        with Operations.context(ctx):
            mod.downgrade()
            mod.downgrade()  # 幂等重跑

        tables_down = set(sa.inspect(conn).get_table_names())
        assert "yp_memory_projection" in tables_down
        item_cols_down = {row[1] for row in conn.execute(sa.text("PRAGMA table_info(yp_memory_item)")).all()}
        assert not ({"search_text", "embedding", "embedding_key", "embedding_dim", "embedding_revision"} & item_cols_down)
        proj_rows = conn.execute(
            sa.text("SELECT item_id, search_text, embedding, embedding_json, embedding_key, embedding_dim FROM yp_memory_projection ORDER BY item_id")
        ).all()
        assert proj_rows == [
            (1, "新投影文本", "[0.3,0.4]", "[0.3,0.4]", "new:d2", 2),
            (2, "主题二\n正文二", None, None, None, None),
        ]

        with Operations.context(ctx):
            mod.upgrade()
        assert "yp_memory_projection" not in set(sa.inspect(conn).get_table_names())
    engine.dispose()
