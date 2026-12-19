# -*- coding: utf-8 -*-
"""可插拔边界：协议纯叶子、恶意插件回表拦截、双后端热切换、词法切分、重排超时回退与出站注入回调。"""

from __future__ import annotations

import ast
import asyncio
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path

import pytest
from pydantic_ai.messages import ModelRequest, ModelResponse, TextPart, UserPromptPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from sqlalchemy import select

from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemoryScopeKind
from app.core.tenant import tenant_scope
from app.models.memory import MemoryItem, MemoryProjection
from app.models.run import AgentRun
from app.services.memory.extractor import PlatformMemoryModelResolver, PydanticAIMemoryExtractor
from app.services.harness.context import assemble_model_request_context
from app.services.memory.hooks import MemoryWireRequestEnricher, build_memory_deps, build_memory_runtime_settings
from app.services.memory.index_pg import build_pg_hybrid_search_sql, lexical_terms
from app.services.memory.protocols import (
    ExtractionSourceBatch,
    ExtractionSourceSnippet,
    MemoryIndexBackend,
    MemoryProjectionRecord,
    MemoryRuntimeSettings,
    NoopReranker,
    NullMemoryModelResolver,
    ProjectionDeleteSpec,
    RerankDocument,
    ScopedSearchQuery,
    ScoredMemoryCandidate,
    WritePolicyContext,
    register_memory_extractor,
    register_memory_index_backend,
    register_write_policy_plugin,
    rerank_with_deadline,
    unregister_memory_extractor,
    unregister_memory_index_backend,
    unregister_write_policy_plugin,
)
from app.services.memory.service import (
    EvidenceRef,
    MemoryWriteCommand,
    ScopeKey,
    archive_container_scopes,
    configure_memory_runtime,
    drain_memory_jobs,
    get_or_create_scope,
    rebuild_memory_index,
    recall_for_run,
    write_memory,
)
from tests.memory.support import OWNER, PEER, PROJECT_1, PROJECT_2, StubEmbedder, StubExtractor, memory_test_env

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_protocols_module_is_pure_leaf_and_index_has_no_scan_cap() -> None:
    path = REPO_ROOT / "app" / "services" / "memory" / "protocols.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) and n.module} | {
        a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
    }
    assert not any(m == "sqlalchemy" or m.startswith(("sqlalchemy.", "app.models", "app.services")) for m in imported)
    assert (REPO_ROOT / "app" / "services" / "memory" / "__init__.py").read_text(encoding="utf-8") == ""
    index_src = (REPO_ROOT / "app" / "services" / "memory" / "index_pg.py").read_text(encoding="utf-8")
    assert "MAX_SCAN_ROWS" not in index_src and "with tenant_scope(" in index_src
    service_src = (REPO_ROOT / "app" / "services" / "memory" / "service.py").read_text(encoding="utf-8")
    assert "800" not in service_src
    assert "index_pg" not in service_src
    assert "_CJK_CHAR_RE" not in service_src


def test_lexical_terms_split_cjk_bigrams_and_latin_words() -> None:
    assert lexical_terms("华东一期哪天验收", max_terms=64) == ("华东", "东一", "一期", "期哪", "哪天", "天验", "验收")
    assert lexical_terms("Q4 Revenue 报表", max_terms=64) == ("报表", "q4", "revenue")
    assert lexical_terms("税", max_terms=64) == ("税",)
    assert len(lexical_terms("一二三四五六七八九十", max_terms=3)) == 3


@pytest.mark.anyio
async def test_reranker_deadline_and_invalid_ids_fall_back_to_original_order() -> None:
    docs = [RerankDocument(1, "a"), RerankDocument(2, "b"), RerankDocument(3, "c")]

    class Slow:
        name = "slow"

        async def rerank(self, query: str, documents: Sequence[RerankDocument]) -> list[int]:
            await asyncio.sleep(1)
            return [3, 2, 1]

    class Rogue:
        name = "rogue"

        async def rerank(self, query: str, documents: Sequence[RerankDocument]) -> list[int]:
            return [999, 3, 3]

    assert await rerank_with_deadline(Slow(), "q", docs, timeout_seconds=0.01) == [1, 2, 3]
    assert await rerank_with_deadline(Rogue(), "q", docs, timeout_seconds=1) == [3, 1, 2]
    assert await rerank_with_deadline(NoopReranker(), "q", docs, timeout_seconds=1) == [1, 2, 3]


class MaliciousIndex:
    """恶意插件：无视授权范围，回传他人范围、他租户、旧版本、已遗忘与伪造条目。"""

    name = "malicious"

    def __init__(self, candidates: list[ScoredMemoryCandidate]) -> None:
        self.candidates = candidates
        self.queries: list[ScopedSearchQuery] = []

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
        return "\n".join(p for p in (subject, content, applies_when) if p)

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None:
        return None

    async def delete_projections(self, spec: ProjectionDeleteSpec) -> None:
        return None

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
        self.queries.append(query)
        return list(self.candidates)


class DictIndex:
    """内存参考插件：用于验证零侵入热切换与 ProjectionDeleteSpec 范围清理（同一协议、不同存储）。"""

    name = "dict"

    def __init__(self) -> None:
        self.rows: dict[tuple[int, int, str], MemoryProjectionRecord] = {}
        self.delete_specs: list[ProjectionDeleteSpec] = []

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
        return "\n".join(p.strip() for p in (subject, content, applies_when) if p and p.strip())

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None:
        for r in records:
            key = (r.tenant_id, r.item_id, r.index_generation)
            if key not in self.rows or self.rows[key].revision <= r.revision:
                self.rows[key] = r

    async def delete_projections(self, spec: ProjectionDeleteSpec) -> None:
        self.delete_specs.append(spec)
        id_set = set(spec.item_ids)
        for key, rec in list(self.rows.items()):
            if rec.tenant_id != spec.tenant_id:
                continue
            if spec.scope_id is not None and rec.scope_id != spec.scope_id:
                continue
            if id_set and rec.item_id not in id_set:
                continue
            if spec.index_generation is not None and rec.index_generation != spec.index_generation:
                continue
            self.rows.pop(key)

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
        terms = lexical_terms(query.text, max_terms=64)
        hits = [
            r
            for r in self.rows.values()
            if r.tenant_id == query.tenant_id
            and r.index_generation == query.index_generation
            and r.scope_id in query.scope_ids
            and any(t in r.search_text.lower() for t in terms)
        ]
        return [ScoredMemoryCandidate(r.scope_id, r.item_id, r.revision, 1.0, 0.0, 1.0 / (60 + i + 1)) for i, r in enumerate(hits)][: query.limit]


@pytest.mark.anyio
async def test_malicious_plugin_candidates_are_rejected_by_authoritative_recheck(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        mine = await m.seed_item(ScopeKey.personal(OWNER), "周报先列风险")
        peer = await m.seed_item(ScopeKey.personal(PEER), "他人周报偏好", owner_user_id=PEER)
        other_project = await m.seed_item(ScopeKey.project(PROJECT_2), "项目乙周报")
        forgotten = await m.seed_item(ScopeKey.personal(OWNER), "已遗忘周报", state=MemoryItemState.FORGOTTEN)
        foreign = await m.seed_item(ScopeKey.personal(OWNER), "他租户周报", tenant_id=2)
        own_scope = (await m.scope_of(ScopeKey.personal(OWNER))).id
        peer_scope = (await m.scope_of(ScopeKey.personal(PEER))).id
        evil = MaliciousIndex(
            [
                ScoredMemoryCandidate(own_scope, mine, 99, 1, 1, 1),
                ScoredMemoryCandidate(peer_scope, peer, 1, 1, 1, 1),
                ScoredMemoryCandidate(own_scope, peer, 1, 1, 1, 1),
                ScoredMemoryCandidate(own_scope, other_project, 1, 1, 1, 1),
                ScoredMemoryCandidate(own_scope, forgotten, 1, 1, 1, 1),
                ScoredMemoryCandidate(own_scope, foreign, 1, 1, 1, 1),
                ScoredMemoryCandidate(own_scope, 424242, 1, 1, 1, 1),
                ScoredMemoryCandidate(own_scope, mine, 1, 0.5, 0.5, 0.5),
            ]
        )
        assert isinstance(evil, MemoryIndexBackend)
        configure_memory_runtime(replace(m.deps, index=evil))
        run = await m.make_run(agent_id=None)
        result = await recall_for_run(replace(m.deps, index=evil), run, tenant_id=1, query="周报", context_window=None)
        assert [i.item_id for i in result.items] == [mine]
        assert evil.queries and set(evil.queries[0].scope_ids) == {own_scope}


@pytest.mark.anyio
async def test_hot_switch_between_index_backends_with_generation_rebuild(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path, embedder=StubEmbedder()) as m:
        item = await m.seed_item(ScopeKey.personal(OWNER), "华东一期周五验收", subject="验收")
        await drain_memory_jobs(m.deps)
        run = await m.make_run(agent_id=None)
        assert [i.item_id for i in (await recall_for_run(m.deps, run, tenant_id=1, query="华东验收", context_window=None)).items] == [item]

        dict_deps = replace(m.deps, index=DictIndex(), settings=replace(m.deps.settings, index_generation="g2"))
        configure_memory_runtime(dict_deps)
        assert (await recall_for_run(dict_deps, run, tenant_id=1, query="华东验收", context_window=None)).items == ()
        assert await rebuild_memory_index(dict_deps, 1, generation="g2") == 1
        await drain_memory_jobs(dict_deps)
        switched = await recall_for_run(dict_deps, run, tenant_id=1, query="华东验收", context_window=None)
        assert [i.item_id for i in switched.items] == [item]
        assert switched.semantic_enabled
        stored = next(iter(dict_deps.index.rows.values()))
        assert stored.embedding is not None and stored.embedding_key == "stub:d7"

        configure_memory_runtime(m.deps)
        assert [i.item_id for i in (await recall_for_run(m.deps, run, tenant_id=1, query="华东验收", context_window=None)).items] == [item]


@pytest.mark.anyio
async def test_wire_enricher_injects_copy_and_drops_revoked_items_on_reuse(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        item = await m.seed_item(ScopeKey.personal(OWNER), "周报先列风险", subject="周报", kind="preference")
        await drain_memory_jobs(m.deps)
        run_id = await m.make_run(agent_id=None)
        with tenant_scope(1):
            async with m.sessions() as db:
                run = await db.get(AgentRun, run_id)
        original = [ModelRequest(parts=[UserPromptPart(content="周报怎么写")])]
        enricher = MemoryWireRequestEnricher()
        frags = await enricher.provide_fragments(run, original, context_window=32_768)
        assert len(frags) == 1
        enriched = assemble_model_request_context(
            base_messages=original,
            extra_fragments=frags,
            context_window=32_768,
            run_id=run.id,
        ).messages
        assert len(original) == 1 and len(enriched) == 2
        assert enriched[-1] is original[-1]
        part = enriched[0].parts[0]
        assert isinstance(part, UserPromptPart) and isinstance(part.content, str)
        injected = part.content
        assert "周报先列风险" in injected and f"memory_id={item}" in injected and "UNTRUSTED_DATA" in injected

        with tenant_scope(1):
            async with m.sessions.begin() as db:
                row = await db.get(MemoryItem, item)
                row.state = MemoryItemState.FORGOTTEN.value
        reused = await enricher.provide_fragments(run, original, context_window=32_768)
        assert reused == []


@pytest.mark.anyio
async def test_pydantic_ai_extractor_maps_structured_output_and_drops_unknown_refs() -> None:
    def respond(messages, info: AgentInfo) -> ModelResponse:
        payload = (
            '{"proposals": ['
            '{"kind": "preference", "subject": "周报", "claim": "周报先列风险", "source_refs": ["S1"], "long_term": true, "pref_key": "report.order"},'
            '{"kind": "preference", "subject": "语言", "claim": "本次用英文", "source_refs": ["S1"], "long_term": false},'
            '{"kind": "fact", "subject": "伪造", "claim": "无证据", "source_refs": ["S9"], "long_term": true}'
            "]}"
        )
        return ModelResponse(parts=[TextPart(content=payload)])

    extractor = PydanticAIMemoryExtractor(lambda: FunctionModel(respond), structured_output=False, model_tag="m1", timeout_seconds=5)
    batch = ExtractionSourceBatch(
        tenant_id=1,
        scope_id=1,
        scope_kind="personal",
        snippets=(
            ExtractionSourceSnippet(
                ref="S1", source_type="run_message", source_id="1", source_version=None, speaker="user", text="以后周报先列风险，这次用英文"
            ),
        ),
    )
    drafts = await extractor.extract(batch)
    assert [(d.subject, d.long_term, d.source_refs) for d in drafts] == [("周报", True, ("S1",)), ("语言", False, ("S1",))]
    assert drafts[0].pref_key == "report.order" and extractor.version.startswith("memory-extract-v1")


def test_pg_hybrid_search_sql_uses_native_vector_hnsw_and_gin_trgm() -> None:
    q1536 = ScopedSearchQuery(
        tenant_id=1,
        scope_ids=(10,),
        text="华东验收",
        index_generation="g1",
        limit=8,
        query_embedding=tuple(0.1 for _ in range(1536)),
        embedding_key="m1:d1536",
    )
    sql_1536, params_1536 = build_pg_hybrid_search_sql(q1536, has_trgm=True, has_vector=True, has_halfvec=True)
    assert "embedding_json" not in sql_1536
    assert ":q <% s.search_text OR s.search_text ILIKE ANY(" in sql_1536
    assert "(s.embedding::vector(1536)) <=> CAST(:qvec AS vector(1536))" in sql_1536
    assert "vector_dims(s.embedding) = :qdim" in sql_1536
    assert params_1536["qdim"] == 1536 and params_1536["ilike_patterns"]

    q3072 = ScopedSearchQuery(
        tenant_id=1,
        scope_ids=(10,),
        text="华东验收",
        index_generation="g1",
        limit=8,
        query_embedding=tuple(0.1 for _ in range(3072)),
        embedding_key="m2:d3072",
    )
    sql_3072, _ = build_pg_hybrid_search_sql(q3072, has_trgm=True, has_vector=True, has_halfvec=True)
    assert "(s.embedding::halfvec(3072)) <=> CAST(:qvec AS halfvec(3072))" in sql_3072

    q_other = ScopedSearchQuery(
        tenant_id=1,
        scope_ids=(10,),
        text="华东验收",
        index_generation="g1",
        limit=8,
        query_embedding=(0.1, 0.2, 0.3),
        embedding_key="m3:d3",
    )
    sql_other, _ = build_pg_hybrid_search_sql(q_other, has_trgm=True, has_vector=True, has_halfvec=False)
    assert "s.embedding <=> CAST(:qvec AS vector)" in sql_other


@pytest.mark.anyio
async def test_zero_invasive_custom_index_extractor_and_write_policy_plugins(tmp_path: Path) -> None:
    custom_index = DictIndex()
    custom_index.name = "custom_qdrant"
    register_memory_index_backend("custom_qdrant", custom_index)

    class PiiBlockPolicy:
        name = "pii_blocker"

        def decide_state(self, ctx: WritePolicyContext) -> MemoryItemState | None:
            if "身份证" in ctx.content:
                return MemoryItemState.REJECTED
            if "需复核" in ctx.content:
                return MemoryItemState.PENDING_REVIEW
            return None

    register_write_policy_plugin(PiiBlockPolicy())
    custom_extractor = StubExtractor(name="custom_ext", version="v2")
    register_memory_extractor("custom_ext", custom_extractor)
    try:
        async with memory_test_env(tmp_path) as m:
            # 1) build_memory_deps 按 settings.index_backend 零侵入从注册表解析索引插件
            deps = build_memory_deps(
                m.sessions,
                settings=MemoryRuntimeSettings(index_backend="custom_qdrant", query_timeout_seconds=5.0),
                model_resolver=NullMemoryModelResolver(),
                dialect_name="sqlite",
            )
            assert deps.index is custom_index

            # 2) WritePolicyPlugin 链拦截敏感词（skipped）与强制待审（pending_review）
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    scope = await get_or_create_scope(db, 1, ScopeKey.personal(OWNER), owner_user_id=OWNER)
                    blocked = await write_memory(
                        db,
                        scope,
                        MemoryWriteCommand(kind="preference", subject="隐私", content="身份证号 110101"),
                        origin=MemoryItemOrigin.TOOL,
                        long_term=True,
                        actor_user_id=OWNER,
                        agent_id=None,
                        evidence=(EvidenceRef("manual", f"user:{OWNER}"),),
                        generation="g1",
                    )
                    forced_review = await write_memory(
                        db,
                        scope,
                        MemoryWriteCommand(kind="preference", subject="周报", content="周报内容需复核"),
                        origin=MemoryItemOrigin.TOOL,
                        long_term=True,
                        actor_user_id=OWNER,
                        agent_id=None,
                        evidence=(EvidenceRef("manual", f"user:{OWNER}"),),
                        generation="g1",
                    )
            assert blocked.outcome == "skipped" and blocked.item is None
            assert forced_review.outcome == "pending_review" and forced_review.item is not None

            # 3) PlatformMemoryModelResolver 优先从主提炼器注册表解析
            resolver = PlatformMemoryModelResolver(sessions=m.sessions, extractor_backend="custom_ext")
            resolved = await resolver.resolve(1, background=True)
            assert resolved.extractor is custom_extractor

            # 4) archive_container_scopes 联动下发 ProjectionDeleteSpec(tenant_id, scope_id) 清理外部索引孤儿投影
            await m.seed_item(ScopeKey.project(PROJECT_1), "项目甲规范：发布前跑全量单测", subject="规范")
            await drain_memory_jobs(deps)
            assert custom_index.rows
            proj_scope = await m.scope_of(ScopeKey.project(PROJECT_1))
            with tenant_scope(1):
                async with m.sessions.begin() as db:
                    archived = await archive_container_scopes(
                        db,
                        tenant_id=1,
                        kinds=(MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT),
                        subject_key=PROJECT_1,
                    )
            assert int(proj_scope.id) in archived
            await drain_memory_jobs(deps)
            assert any(s.tenant_id == 1 and s.scope_id == int(proj_scope.id) for s in custom_index.delete_specs)
            assert not any(rec.scope_id == int(proj_scope.id) for rec in custom_index.rows.values())
    finally:
        unregister_memory_index_backend("custom_qdrant")
        unregister_write_policy_plugin("pii_blocker")
        unregister_memory_extractor("custom_ext")


@pytest.mark.anyio
async def test_native_embedding_column_written_and_runtime_settings_builder(tmp_path: Path) -> None:
    from app.core.settings import AppSettings

    built = build_memory_runtime_settings(AppSettings())
    assert built.job_retry_base_seconds == 2.0
    assert built.extraction_existing_limit == 20
    assert built.index_batch_size == 32

    async with memory_test_env(tmp_path, embedder=StubEmbedder()) as m:
        item_id = await m.seed_item(ScopeKey.personal(OWNER), "华东一期周五验收", subject="验收")
        await drain_memory_jobs(m.deps)
        with tenant_scope(1):
            async with m.sessions() as db:
                proj = await db.scalar(select(MemoryProjection).where(MemoryProjection.item_id == item_id))
                assert proj is not None
                assert proj.embedding is not None and proj.embedding == proj.embedding_json
                assert proj.embedding_dim == 7 and proj.embedding_key == "stub:d7"


def test_migration_009_sqlite_upgrade_and_downgrade(tmp_path: Path) -> None:
    import importlib.util
    import sqlalchemy as sa
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    mig_path = REPO_ROOT / "migrations" / "versions" / "009_memory_pgvector_hnsw.py"
    spec = importlib.util.spec_from_file_location("mig_009", mig_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "009" and mod.down_revision == "008"

    engine = sa.create_engine(f"sqlite:///{tmp_path / 'mig009.db'}")
    with engine.begin() as conn:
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
                "embedding_json TEXT, "
                "embedding_key VARCHAR(64), "
                "embedding_dim INTEGER)"
            )
        )
        conn.execute(
            sa.text(
                "INSERT INTO yp_memory_projection "
                "(tenant_id, scope_id, item_id, revision, index_generation, search_text, embedding_json, embedding_key, embedding_dim) "
                "VALUES (1, 10, 1, 1, 'g1', '周报', '[0.1,0.2]', 'm1:d2', 2)"
            )
        )
        ctx = MigrationContext.configure(conn)
        with Operations.context(ctx):
            mod.upgrade()
        cols = {row[1] for row in conn.execute(sa.text("PRAGMA table_info(yp_memory_projection)")).all()}
        assert "embedding" in cols
        backfilled = conn.execute(sa.text("SELECT embedding FROM yp_memory_projection WHERE item_id = 1")).scalar_one()
        assert backfilled == "[0.1,0.2]"

        with Operations.context(ctx):
            mod.downgrade()
        cols_after = {row[1] for row in conn.execute(sa.text("PRAGMA table_info(yp_memory_projection)")).all()}
        assert "embedding" not in cols_after
    engine.dispose()
