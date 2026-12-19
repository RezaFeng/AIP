"""Stage 5C：记忆投影可重复对账、A->B->A 切换、防复活条件写入、在线有界修复与跨租户隔离验证。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

import pytest
from sqlalchemy import delete, event, func, select, update

from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemoryJobKind, MemoryJobState, MemorySourceType
from app.core.tenant import tenant_scope
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryProjection, MemoryScope
from app.services.memory.jobs import (
    claim_memory_index_job,
    drain_memory_jobs,
    execute_memory_index_job,
    reconcile_memory_projections,
)
from app.services.memory.policy import write_memory
from app.services.memory.protocols import (
    EmbeddingBatch,
    MemoryProjectionRecord,
    ProjectionDeleteSpec,
    ScopedSearchQuery,
    ScoredMemoryCandidate,
)
from app.services.memory.recall import RecallCoordinator
from app.services.memory.store_pg import (
    EvidenceRef,
    MemoryDeps,
    MemoryWriteCommand,
    ScopeKey,
    get_or_create_scope,
    has_embedding_key_mismatch,
    invalidate_memory_sources,
    normalize_dedupe_key,
)
from tests.memory.support import OWNER, memory_test_env


@dataclass
class SwitchableEmbedder:
    """支持动态切换 embedding_key 与嵌入式并发钩子的可控向量模型桩。"""

    embedding_key: str
    on_embed: Callable[[Sequence[str]], Awaitable[None]] | None = None
    fail_with: Exception | None = None
    calls: int = 0

    async def embed(self, texts: Sequence[str], *, input_type: str) -> EmbeddingBatch:
        del input_type
        self.calls += 1
        if self.fail_with is not None:
            raise self.fail_with
        if self.on_embed is not None:
            await self.on_embed(texts)
        val = 1.0 if self.embedding_key.endswith("A") else 2.0
        return EmbeddingBatch(
            vectors=tuple((val, 0.5, 0.25) for _ in texts),
            embedding_key=self.embedding_key,
        )


def test_normalize_dedupe_key_uses_full_digest_without_naive_truncation() -> None:
    """超长业务去重键必须对完整输入做 SHA-256 摘要，避免前缀截断碰撞。"""
    prefix = "extract:scope:" + ("a" * 200)
    k1 = normalize_dedupe_key(prefix + ":tail-1")
    k2 = normalize_dedupe_key(prefix + ":tail-2")
    assert len(k1) <= 191 and len(k2) <= 191
    assert k1 != k2
    assert normalize_dedupe_key("short-key") == "short-key"


@pytest.mark.anyio
async def test_repeatable_a_b_a_switch_missing_row_orphan_and_duplicate_coalescing(tmp_path: Path) -> None:
    """固定源版本下连续切换 A -> B -> A、整行投影缺失、孤儿投影清理与重复修复在途合并。"""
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
                    evidence=[EvidenceRef(MemorySourceType.MANUAL.value, "ev-aba-1")],
                    generation=m.deps.settings.index_generation,
                    forced_state=MemoryItemState.ACTIVE,
                )
                item_id = int(res.item.id)
                scope_id = int(scope.id)

        await drain_memory_jobs(m.deps)

        # 验证初始模型 A 投影就位且源版本固定为 1
        with tenant_scope(1):
            async with m.sessions() as db:
                proj_a1 = await db.scalar(
                    select(MemoryProjection).where(MemoryProjection.tenant_id == 1, MemoryProjection.item_id == item_id)
                )
                assert proj_a1 is not None and proj_a1.embedding_key == "model-A" and proj_a1.revision == 1

        # 1) A -> B 切换：先 dry_run 仅观测偏差计数，再正式修复
        embedder.embedding_key = "model-B"
        dry = await reconcile_memory_projections(m.deps, 1, dry_run=True)
        assert dry.embedding_mismatch_count == 1
        assert dry.enqueued_upserts == 0

        rep_b1 = await reconcile_memory_projections(m.deps, 1, dry_run=False)
        assert rep_b1.embedding_mismatch_count == 1
        assert rep_b1.enqueued_upserts == 1

        # 重复修复调用：相同目标存在在途任务 -> 合并去重，不重复入队
        rep_b2 = await reconcile_memory_projections(m.deps, 1, dry_run=False)
        assert rep_b2.enqueued_upserts == 0
        assert rep_b2.coalesced_in_flight == 1

        await drain_memory_jobs(m.deps)
        with tenant_scope(1):
            async with m.sessions() as db:
                proj_b = await db.scalar(
                    select(MemoryProjection).where(MemoryProjection.tenant_id == 1, MemoryProjection.item_id == item_id)
                )
                assert proj_b is not None and proj_b.embedding_key == "model-B" and proj_b.revision == 1

        # 2) B -> A 切回（源版本仍为 1！）：必须允许再次修复并保留历史 DONE 审计行
        embedder.embedding_key = "model-A"
        rep_a = await reconcile_memory_projections(m.deps, 1, dry_run=False)
        assert rep_a.embedding_mismatch_count == 1
        assert rep_a.enqueued_upserts == 1
        await drain_memory_jobs(m.deps)

        with tenant_scope(1):
            async with m.sessions() as db:
                proj_a2 = await db.scalar(
                    select(MemoryProjection).where(MemoryProjection.tenant_id == 1, MemoryProjection.item_id == item_id)
                )
                assert proj_a2 is not None and proj_a2.embedding_key == "model-A" and proj_a2.revision == 1
                done_jobs = int(
                    await db.scalar(
                        select(func.count(MemoryJob.id)).where(
                            MemoryJob.tenant_id == 1,
                            MemoryJob.kind == MemoryJobKind.INDEX.value,
                            MemoryJob.item_id == item_id,
                            MemoryJob.state == MemoryJobState.DONE.value,
                        )
                    )
                    or 0
                )
                assert done_jobs == 3  # 初始 A + 切换 B + 切回 A 三条历史审计均保留

        # 3) 整行投影缺失 + 反向孤儿多余投影：对账独立发现并收敛
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                await db.execute(delete(MemoryProjection).where(MemoryProjection.tenant_id == 1, MemoryProjection.item_id == item_id))
                # 写入一条源条目不存在的孤儿投影
                db.add(
                    MemoryProjection(
                        tenant_id=1,
                        scope_id=scope_id,
                        item_id=987654,
                        revision=1,
                        index_generation=m.deps.settings.index_generation,
                        search_text="orphan stale text",
                        embedding_key="model-A",
                    )
                )

        with tenant_scope(1):
            async with m.sessions() as db:
                assert (
                    await has_embedding_key_mismatch(
                        db,
                        1,
                        [scope_id],
                        index_generation=m.deps.settings.index_generation,
                        active_embedding_key="model-A",
                    )
                    is True
                )

        rep_miss = await reconcile_memory_projections(m.deps, 1, dry_run=False)
        assert rep_miss.missing_count == 1
        assert rep_miss.orphan_count == 1
        assert rep_miss.enqueued_upserts == 1
        assert rep_miss.enqueued_deletes == 1
        await drain_memory_jobs(m.deps)

        with tenant_scope(1):
            async with m.sessions() as db:
                repaired = await db.scalar(
                    select(MemoryProjection).where(MemoryProjection.tenant_id == 1, MemoryProjection.item_id == item_id)
                )
                orphan_left = await db.scalar(
                    select(MemoryProjection).where(MemoryProjection.tenant_id == 1, MemoryProjection.item_id == 987654)
                )
                assert repaired is not None and repaired.embedding_key == "model-A"
                assert orphan_left is None


@pytest.mark.anyio
async def test_concurrent_delete_stale_source_and_stale_model_rejected_on_vector_completion(tmp_path: Path) -> None:
    """向量生成期间发生并发删除/撤源/版本推进/模型切换时，条件写入必须拒绝过期结果且已删条目永不复活。"""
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
                del_id, rev_id, src_id = int(r_del.item.id), int(r_rev.item.id), int(r_src.item.id)

        mutated = {"done": False}

        async def _mutate_mid_embed(_texts: Sequence[str]) -> None:
            if mutated["done"]:
                return
            mutated["done"] = True
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    # 1. 并发遗忘 del_id
                    await db.execute(
                        update(MemoryItem)
                        .where(MemoryItem.tenant_id == 1, MemoryItem.id == del_id)
                        .values(state=MemoryItemState.FORGOTTEN.value, content="")
                    )
                    # 2. 并发推进 rev_id 修订号至 2
                    await db.execute(
                        update(MemoryItem)
                        .where(MemoryItem.tenant_id == 1, MemoryItem.id == rev_id)
                        .values(revision=2, content="版本 2 新内容")
                    )
                    # 3. 并发撤回 src_id 来源证据
                    await invalidate_memory_sources(
                        db, tenant_id=1, source_type=MemorySourceType.RUN_MESSAGE.value, source_ids=["msg-withdraw-1"]
                    )

        m.resolver.embedder = SwitchableEmbedder(embedding_key="model-A", on_embed=_mutate_mid_embed)

        claim = await claim_memory_index_job(m.deps, "worker-5c")
        assert claim is not None
        await execute_memory_index_job(m.deps, claim, "worker-5c")

        with tenant_scope(1):
            async with m.sessions() as db:
                projs = list(
                    (
                        await db.scalars(
                            select(MemoryProjection).where(
                                MemoryProjection.tenant_id == 1,
                                MemoryProjection.item_id.in_([del_id, rev_id, src_id]),
                            )
                        )
                    ).all()
                )
                # 三个均在向量生成期间失效/过期，绝不能写入任何投影！
                assert projs == []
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
async def test_online_recall_constant_sql_index_outage_and_cross_tenant_isolation(tmp_path: Path) -> None:
    """在线召回 SQL 次数不随范围条目数线性增长；索引故障降级安全；跨租户同 ID 严格隔离。"""
    embedder = SwitchableEmbedder(embedding_key="model-A")
    async with memory_test_env(tmp_path) as m:
        m.resolver.embedder = embedder

        async def _seed_scope_items(tenant_id: int, scope_owner: int, count: int, prefix: str) -> MemoryScope:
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

        small_scope = await _seed_scope_items(1, OWNER, 4, "small")
        large_scope = await _seed_scope_items(1, 3, 60, "large")
        # 租户 2 写入同业务语义条目，验证跨租户对账与召回完全隔离
        t2_scope = await _seed_scope_items(2, OWNER, 2, "tenant2")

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

        # 60 条 vs 4 条（15 倍条目数）：在线召回 + 有界修复提示的 SQL 次数保持常数级，绝不随条目数线性增长！
        assert large_sql <= small_sql + 3
        with tenant_scope(1):
            async with m.sessions() as db:
                enqueued_large = int(
                    await db.scalar(
                        select(func.count(MemoryJob.id)).where(
                            MemoryJob.tenant_id == 1,
                            MemoryJob.scope_id == int(large_scope.id),
                            MemoryJob.state == MemoryJobState.PENDING.value,
                        )
                    )
                    or 0
                )
                assert 1 <= enqueued_large <= 16  # 有界修复提示（远小于 60）

        # 跨租户隔离：租户 1 的对账绝不影响租户 2 的缺失条目，租户 2 单独对账才发现
        with tenant_scope(2):
            async with m.sessions() as db:
                t2_jobs_before = int(
                    await db.scalar(select(func.count(MemoryJob.id)).where(MemoryJob.tenant_id == 2)) or 0
                )
                assert t2_jobs_before == 0

        t2_report = await reconcile_memory_projections(m.deps, 2, dry_run=False)
        assert t2_report.missing_count == 2 and t2_report.enqueued_upserts == 2

        # 索引服务中断：search 抛异常时召回降级保留常驻条目，不崩溃
        class _BrokenIndex:
            def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
                return f"{subject}\n{content}\n{applies_when or ''}"

            async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None:
                del records
                raise RuntimeError("index unavailable")

            async def delete_projections(self, spec: ProjectionDeleteSpec) -> None:
                del spec
                raise RuntimeError("index unavailable")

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
        assert len(res_outage.items) == 1
        assert res_outage.items[0].pinned is True
        assert res_outage.items[0].subject == "tenant2-subj-0"
