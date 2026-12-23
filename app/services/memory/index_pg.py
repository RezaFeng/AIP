# -*- coding: utf-8 -*-
"""同库记忆检索插件：直查 loom_memory_item（PG 真 SQL CTE 双路 RRF；非 PG 测试方言轻量词法查询）。"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import re
from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from app.core.tenant import tenant_scope
from app.services.memory.protocols import ScopedSearchQuery, ScoredMemoryCandidate
from app.services.memory.store_pg import build_search_text, encode_embedding

RRF_K, TERM_WEIGHT, TRIGRAM_WEIGHT, EXACT_WEIGHT, TRIGRAM_THRESHOLD = 60, 0.6, 0.3, 0.1, 0.3
HNSW_VECTOR_DIMS, HNSW_HALFVEC_DIM = frozenset({768, 1024, 1536}), 3072
_CJK_RE, _WORD_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]+"), re.compile(r"[0-9a-z]+")
_EMPTY_CTE = "{name} AS (SELECT 0::bigint AS scope_id, 0::bigint AS item_id, 0::int AS revision, 0.0::float8 AS {col}, 0::bigint AS rnk WHERE false)"


def lexical_terms(query: str, *, max_terms: int) -> tuple[str, ...]:
    norm = (query or "").strip().lower()
    terms = [t for run in _CJK_RE.findall(norm) for t in ([run] if len(run) == 1 else (run[i : i + 2] for i in range(len(run) - 1)))]
    terms.extend(w for w in _WORD_RE.findall(norm) if len(w) >= 2)
    return tuple(dict.fromkeys(terms))[: max(1, max_terms)]


@dataclass(frozen=True, slots=True)
class MemoryIndexDeps:
    sessions: async_sessionmaker[AsyncSession]
    max_query_terms: int = 64


def _candidates(rows: Sequence[object]) -> list[ScoredMemoryCandidate]:
    return [
        ScoredMemoryCandidate(
            int(r.scope_id), int(r.item_id), int(r.revision), float(r.lexical_score or 0.0), float(r.semantic_score or 0.0), float(r.fused_score or 0.0)
        )
        for r in rows
    ]


def build_pg_hybrid_search_sql(
    query: ScopedSearchQuery, *, has_trgm: bool, has_vector: bool, has_halfvec: bool, max_query_terms: int = 64
) -> tuple[str, dict[str, object]]:
    use_vec = has_vector and query.query_embedding is not None and query.embedding_key is not None
    terms = list(lexical_terms(query.text, max_terms=max_query_terms))
    params: dict[str, object] = {
        "tenant_id": query.tenant_id,
        "scope_ids": list(query.scope_ids),
        "rrf_k": RRF_K,
        "limit": int(query.limit),
        "candidate_limit": max(int(query.limit) * 4, 32),
    }
    if raw := query.text.strip():
        esc = lambda v: v.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")  # noqa: E731
        pats = list(dict.fromkeys([*(f"%{esc(t)}%" for t in terms if t), f"%{esc(raw)}%"]))
        trgm = "word_similarity(:q, s.search_text)" if has_trgm else "0.0"
        gin = (
            "AND (:q <% s.search_text OR s.search_text ILIKE ANY(CAST(:ilike_patterns AS text[])))"
            if has_trgm and pats
            else "AND (:q <% s.search_text)"
            if has_trgm
            else "AND s.search_text ILIKE ANY(CAST(:ilike_patterns AS text[]))"
            if pats
            else "AND strpos(lower(s.search_text), lower(:q)) > 0"
        )
        lexical_sql = (
            "lex_candidates AS (SELECT s.scope_id, s.id AS item_id, s.revision, s.search_text FROM loom_memory_item s "
            f"WHERE s.tenant_id = :tenant_id AND s.scope_id IN :scope_ids AND s.state = 'active' AND s.is_deleted = 0 {gin}), "
            "lex AS (SELECT s.scope_id, s.item_id, s.revision, "
            f"(th.term_hits / GREATEST(:n_terms, 1)) * {TERM_WEIGHT} + {trgm} * {TRIGRAM_WEIGHT} "
            f"+ CASE WHEN strpos(lower(s.search_text), lower(:q)) > 0 THEN {EXACT_WEIGHT} ELSE 0.0 END AS lexical_score, "
            f"th.term_hits, {trgm} AS trigram_score, strpos(lower(s.search_text), lower(:q)) > 0 AS exact_hit FROM lex_candidates s "
            "CROSS JOIN LATERAL (SELECT count(*)::float8 AS term_hits FROM unnest(CAST(:terms AS text[])) AS t(term) "
            "WHERE strpos(lower(s.search_text), t.term) > 0) th), "
            "lex_ranked AS (SELECT scope_id, item_id, revision, lexical_score, ROW_NUMBER() OVER (ORDER BY lexical_score DESC, item_id ASC) AS rnk FROM ("
            "SELECT scope_id, item_id, revision, lexical_score FROM lex WHERE term_hits > 0 OR exact_hit OR trigram_score >= :trgm_threshold "
            "ORDER BY lexical_score DESC, item_id ASC LIMIT :candidate_limit) lex_top)"
        )
        params.update(q=raw, terms=terms, n_terms=len(terms), trgm_threshold=TRIGRAM_THRESHOLD, **({"ilike_patterns": pats} if pats else {}))
    else:
        lexical_sql = _EMPTY_CTE.format(name="lex_ranked", col="lexical_score")
    if use_vec and query.query_embedding is not None:
        qdim = len(query.query_embedding)
        dist = (
            f"(s.embedding::vector({qdim})) <=> CAST(:qvec AS vector({qdim}))"
            if qdim in HNSW_VECTOR_DIMS
            else f"(s.embedding::halfvec({HNSW_HALFVEC_DIM})) <=> CAST(:qvec AS halfvec({HNSW_HALFVEC_DIM}))"
            if qdim == HNSW_HALFVEC_DIM and has_halfvec
            else "s.embedding <=> CAST(:qvec AS vector)"
        )
        semantic_sql = (
            f"sem_top AS (SELECT s.scope_id, s.id AS item_id, s.revision, 1.0 - ({dist}) AS semantic_score, ({dist}) AS dist "
            "FROM loom_memory_item s WHERE s.tenant_id = :tenant_id AND s.scope_id IN :scope_ids AND s.state = 'active' AND s.is_deleted = 0 "
            "AND s.embedding IS NOT NULL AND s.embedding_key = :embedding_key AND s.embedding_revision = s.revision AND vector_dims(s.embedding) = :qdim "
            f"ORDER BY {dist} LIMIT :candidate_limit), "
            "sem_ranked AS (SELECT scope_id, item_id, revision, semantic_score, ROW_NUMBER() OVER (ORDER BY dist ASC, item_id ASC) AS rnk FROM sem_top)"
        )
        params.update(qvec=encode_embedding(query.query_embedding), embedding_key=query.embedding_key, qdim=qdim)
    else:
        semantic_sql = _EMPTY_CTE.format(name="sem_ranked", col="semantic_score")
    sql = (
        f"WITH {lexical_sql}, {semantic_sql}, "
        "fused AS (SELECT COALESCE(l.scope_id, v.scope_id) AS scope_id, COALESCE(l.item_id, v.item_id) AS item_id, "
        "COALESCE(l.revision, v.revision) AS revision, COALESCE(l.lexical_score, 0.0) AS lexical_score, COALESCE(v.semantic_score, 0.0) AS semantic_score, "
        "COALESCE(1.0 / (:rrf_k + l.rnk), 0.0) + COALESCE(1.0 / (:rrf_k + v.rnk), 0.0) AS fused_score "
        "FROM lex_ranked l FULL OUTER JOIN sem_ranked v ON l.item_id = v.item_id) "
        "SELECT scope_id, item_id, revision, lexical_score, semantic_score, fused_score FROM fused ORDER BY fused_score DESC, item_id ASC LIMIT :limit"
    )
    return sql, params


async def search_item_lexical_sqlite(deps: MemoryIndexDeps, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
    if not query.scope_ids or query.limit <= 0 or not (raw := query.text.strip()):
        return []
    terms = lexical_terms(raw, max_terms=deps.max_query_terms)
    params: dict[str, object] = {
        "tenant_id": query.tenant_id,
        "scope_ids": list(query.scope_ids),
        "q": raw.lower(),
        "rrf_k": RRF_K,
        "limit": int(query.limit),
        **{f"t{i}": t for i, t in enumerate(terms)},
    }
    hit = " + ".join(f"(CASE WHEN instr(lower(search_text), :t{i}) > 0 THEN 1.0 ELSE 0.0 END)" for i in range(len(terms))) or "0.0"
    sql = (
        f"WITH lex AS (SELECT scope_id, id AS item_id, revision, (({hit}) / {max(1, len(terms))}.0) * {TERM_WEIGHT} "
        f"+ (CASE WHEN instr(lower(search_text), :q) > 0 THEN {EXACT_WEIGHT} ELSE 0.0 END) AS lexical_score "
        "FROM loom_memory_item WHERE tenant_id = :tenant_id AND scope_id IN :scope_ids AND state = 'active' AND is_deleted = 0), "
        "ranked AS (SELECT scope_id, item_id, revision, lexical_score, ROW_NUMBER() OVER (ORDER BY lexical_score DESC, item_id) AS rnk "
        "FROM lex WHERE lexical_score > 0) "
        "SELECT scope_id, item_id, revision, lexical_score, 0.0 AS semantic_score, 1.0 / (:rrf_k + rnk) AS fused_score FROM ranked ORDER BY rnk LIMIT :limit"
    )
    with tenant_scope(query.tenant_id):
        async with deps.sessions() as db:
            return _candidates((await db.execute(text(sql).bindparams(bindparam("scope_ids", expanding=True)), params)).all())


class PgHybridMemoryIndex:
    """单表同库记忆检索实现：PG 走 pg_trgm + pgvector 双路 RRF；非 PG 测试方言走轻量词法查询。"""

    name = "pg_hybrid"

    def __init__(self, deps: MemoryIndexDeps, *, dialect_name: str = "postgresql") -> None:
        self._deps, self._dialect_name, self._extensions, self._has_halfvec = deps, dialect_name, None, False

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str:
        return build_search_text(subject, content, applies_when)

    def reset_capabilities(self) -> None:
        self._extensions, self._has_halfvec = None, False

    async def available_extensions(self, tenant_id: int) -> frozenset[str]:
        if self._extensions is None:
            with tenant_scope(tenant_id):
                async with self._deps.sessions() as db:
                    rows = await db.execute(text("SELECT extname FROM pg_extension WHERE extname IN ('pg_trgm', 'vector')"))
                    self._extensions = frozenset(str(r[0]) for r in rows)
                    self._has_halfvec = bool(await db.scalar(text("SELECT to_regtype('halfvec') IS NOT NULL"))) if "vector" in self._extensions else False
        return self._extensions

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]:
        if not query.scope_ids or query.limit <= 0:
            return []
        if self._dialect_name != "postgresql":
            return await search_item_lexical_sqlite(self._deps, query)
        exts = await self.available_extensions(query.tenant_id)
        has_trgm, has_vec = "pg_trgm" in exts, "vector" in exts
        if not query.text.strip() and not (has_vec and query.query_embedding is not None and query.embedding_key is not None):
            return []
        sql, params = build_pg_hybrid_search_sql(
            query, has_trgm=has_trgm, has_vector=has_vec, has_halfvec=self._has_halfvec, max_query_terms=self._deps.max_query_terms
        )
        with tenant_scope(query.tenant_id):
            async with self._deps.sessions() as db:
                return _candidates((await db.execute(text(sql).bindparams(bindparam("scope_ids", expanding=True)), params)).all())


def build_same_database_memory_index(deps: MemoryIndexDeps, *, dialect_name: str) -> PgHybridMemoryIndex:
    return PgHybridMemoryIndex(deps, dialect_name=dialect_name)
