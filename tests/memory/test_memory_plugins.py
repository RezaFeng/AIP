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

from app.core.enums.memory import MemoryItemState
from app.core.tenant import tenant_scope
from app.models.memory import MemoryItem
from app.models.run import AgentRun
from app.services.memory.extractor import PydanticAIMemoryExtractor
from app.services.memory.hooks import MemoryWireRequestEnricher
from app.services.memory.index_pg import lexical_terms
from app.services.memory.protocols import (
    ExtractionSourceBatch,
    ExtractionSourceSnippet,
    MemoryIndexBackend,
    MemoryProjectionRecord,
    NoopReranker,
    RerankDocument,
    ScopedSearchQuery,
    ScoredMemoryCandidate,
    rerank_with_deadline,
)
from app.services.memory.service import (
    ScopeKey,
    configure_memory_runtime,
    drain_memory_jobs,
    rebuild_memory_index,
    recall_for_run,
)
from tests.memory.support import OWNER, PEER, PROJECT_2, StubEmbedder, memory_test_env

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

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None:
        return None

    async def delete_projections(self, tenant_id: int, item_ids: Sequence[int], *, index_generation: str | None = None) -> None:
        return None

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
        self.queries.append(query)
        return list(self.candidates)


class DictIndex:
    """内存参考插件：用于验证热切换（同一协议、不同存储）。"""

    name = "dict"

    def __init__(self) -> None:
        self.rows: dict[tuple[int, int, str], MemoryProjectionRecord] = {}

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None:
        for r in records:
            key = (r.tenant_id, r.item_id, r.index_generation)
            if key not in self.rows or self.rows[key].revision <= r.revision:
                self.rows[key] = r

    async def delete_projections(self, tenant_id: int, item_ids: Sequence[int], *, index_generation: str | None = None) -> None:
        for key in [k for k in self.rows if k[0] == tenant_id and k[1] in set(item_ids) and (index_generation is None or k[2] == index_generation)]:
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
        enriched = await enricher(run, original, context_window=32_768)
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
        reused = await enricher(run, original, context_window=32_768)
        assert reused == original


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
