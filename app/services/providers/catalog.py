# -*- coding: utf-8 -*-
"""内网与云端供应商连接、逻辑模型目录、多槽位默认模型、引用盘点迁移与治理发布适配器领域服务（v2）。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import nullcontext, suppress
import hashlib
import json
from typing import Any, Literal

from pydantic import SecretStr
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_provider_credentials, encrypt_provider_credentials
from app.core.custom_exception import CustomException
from app.core.enums.governance import (
    ApprovalTicketState, AssetOwnerScope, AssetPublishStatus, GrantAccessLevel, GranteeType, PermissionCode, ResourceType,
)
from app.core.enums.model import (
    ModelCapability, ModelDefaultSlot, ModelKind, ModelProbeStatus, ProviderAuthType, ProviderKind,
)
from app.core.registry import PluginSlot
from app.core.security import RequestActorContext
from app.core.tenant import system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.schemas.provider import (
    ConnectionTestOut, DiscoveredModelOut, ModelAgentReferenceOut, ModelCreateIn, ModelDeactivateOut,
    ModelDefaultsOut, ModelDefaultsUpdateIn, ModelDiscoveryOut, ModelImportIn, ModelImportOut,
    ModelMigrationIn, ModelOut, ModelPageOut, ModelReferencesOut, ModelTestOut, ModelUpdateIn,
    ProviderCreateIn, ProviderDeactivateIn, ProviderDeactivateOut, ProviderKindOut, ProviderOut,
    ProviderPageOut, ProviderReferencesOut, ProviderUpdateIn, StandardModelOut,
)
from app.services.auth.grants import GrantPrincipalContext, compute_share_scopes, revoke_all_grants_for_resource, upsert_resource_grant
from app.services.auth.hooks import AssetPublicationMeta, register_asset_publication_adapter, register_grant_target_validator
from app.services.auth.identity import audit
from app.services.providers.availability import (
    check_model_eligibility, current_tenant_id_or_zero, effective_capabilities, filter_authorized_model_ids,
    load_default_slots_by_model, load_effective_default_slot_map, load_platform_granted_model_ids,
    model_availability_notice, native_capabilities, platform_granted_model_ids_subquery,
    record_model_availability, resolve_default_slot_model_id, resolve_grant_principal_context,
)
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    infer_model_kind, list_standard_models, normalize_standard_model_id, resolve_dialect,
    resolve_effective_context_window, supports_reasoning_effort, validate_base_url, validate_headers,
)
from app.services.providers.gateway import build_model_target
from app.services.providers.probe import probe_model, probe_provider

PROVIDER_KINDS: tuple[ProviderKindOut, ...] = (
    ProviderKindOut(
        kind=ProviderKind.OPENAI_CHAT, display_name="OpenAI Chat Completions (/chat/completions)",
        description="标准 OpenAI Chat Completions 协议（兼容 OpenAI、DeepSeek、vLLM、SGLang、MindIE、TEI 等网关）",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK], suggested_base_url="http://127.0.0.1:8000/v1",
    ),
    ProviderKindOut(
        kind=ProviderKind.OPENAI_RESPONSES, display_name="OpenAI Responses API (/responses)",
        description="OpenAI 官方 Responses 协议，原生支持推理条目、结构化输出与工具调用流",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK], suggested_base_url="https://api.openai.com/v1",
    ),
)
_SLOT_ALLOWED_KINDS = {
    ModelDefaultSlot.CHAT: ModelKind.CHAT, ModelDefaultSlot.SUMMARY: ModelKind.CHAT,
    ModelDefaultSlot.EMBEDDING: ModelKind.EMBEDDING, ModelDefaultSlot.RERANK: ModelKind.RERANK,
}
_USAGE_FIELD_ORDER: tuple[Literal["default", "summary", "fallback"], ...] = ("default", "summary", "fallback")
_PASSTHROUGH_SOURCES = frozenset({
    "user_id", "username", "session_id", "thread_id", "run_id", "trace_id",
    "tenant_id", "tenant_slug", "employee_no", "org_code",
})
_SECRET_KEYS = ("api_key", "access_key", "secret_key", "client_id", "client_secret")
_PROVIDER_REQ_FIELDS = {"name", "kind", "auth_type", "connect_timeout_seconds", "first_token_timeout_seconds", "stream_idle_timeout_seconds", "status"}
_PROVIDER_MUTABLE_FIELDS = (*_PROVIDER_REQ_FIELDS, "max_concurrency", "remark")
_MODEL_REQ_FIELDS = {"external_id", "display_name", "model_kind", "status"}
_MODEL_MUTABLE_FIELDS = (*_MODEL_REQ_FIELDS, "context_window", "max_output_tokens", "embedding_dimensions")

ProviderInvalidationBroadcaster = Callable[..., Awaitable[None]]
_PROVIDER_INVALIDATION_BROADCASTER: PluginSlot[ProviderInvalidationBroadcaster] = PluginSlot("providers.catalog.invalidation_broadcaster")


def _scope_ctx(cross_tenant: bool, reason: str):
    return system_cross_tenant_scope(reason) if cross_tenant else nullcontext()


def list_provider_kinds() -> list[ProviderKindOut]:
    return list(PROVIDER_KINDS)


async def get_provider_or_404(db: AsyncSession, provider_id: int) -> ProviderConnection:
    provider = await db.get(ProviderConnection, provider_id)
    if provider is None or provider.is_deleted != 0:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="供应商连接不存在")
    return provider


async def get_model_or_404(db: AsyncSession, model_id: int) -> ModelCatalog:
    model = await db.get(ModelCatalog, model_id)
    if model is None or model.is_deleted != 0:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="模型不存在")
    return model


async def _db_write(db: AsyncSession, *, commit: bool) -> None:
    try:
        await (db.commit() if commit else db.flush())
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="CONFLICT", detail="连接名称或模型 ID 已存在") from None


async def commit_catalog(db: AsyncSession) -> None:
    await _db_write(db, commit=True)


async def flush_catalog(db: AsyncSession) -> None:
    await _db_write(db, commit=False)


def _require_can_mutate_asset(resource_tenant_id: int | None, actor: RequestActorContext | None, *, asset_label: str) -> None:
    if resource_tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail=f"仅平台超级管理员可管理平台级{asset_label}")


def _require_version(entity: ProviderConnection | ModelCatalog, expected_version: int, label: str) -> None:
    if entity.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=f"{label}版本已变化，请刷新后重试")


async def _require_model_visible(db: AsyncSession, model: ModelCatalog, actor: RequestActorContext | None) -> None:
    if model.tenant_id is None and actor is not None and not actor.is_platform_admin:
        granted = await load_platform_granted_model_ids(db, actor.tenant_id, [int(model.id)])
        if model.published_version is None or int(model.id) not in granted:
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="模型不存在")


async def _active_provider_models(db: AsyncSession, provider_id: int) -> list[ModelCatalog]:
    return list((await db.scalars(
        select(ModelCatalog).where(ModelCatalog.provider_id == provider_id, ModelCatalog.is_deleted == 0).order_by(ModelCatalog.id.asc())
    )).all())


def _provider_refs_out(
    provider_id: int, models: Sequence[ModelCatalog], refs_by_model: Mapping[int, ModelReferencesOut], agents_by_id: Mapping[int, AgentConfig],
) -> ProviderReferencesOut:
    model_ids = [int(m.id) for m in models]
    return ProviderReferencesOut(
        provider_id=provider_id, model_ids=model_ids, total_agents=len(agents_by_id),
        models=[refs_by_model[mid] for mid in model_ids if mid in refs_by_model],
    )


def _can_edit_provider(provider: ProviderConnection, actor: RequestActorContext | None) -> bool:
    if actor is None:
        return False
    if provider.tenant_id is None:
        return actor.is_platform_admin
    return actor.is_platform_admin or (actor.has_permission(PermissionCode.PROVIDER_MANAGE) and int(provider.tenant_id) == int(actor.tenant_id))


def _serialize_provider(provider: ProviderConnection, *, actor: RequestActorContext | None = None) -> ProviderOut:
    return ProviderOut.model_validate(provider).model_copy(update={
        "owner_scope": AssetOwnerScope.PLATFORM if provider.tenant_id is None else AssetOwnerScope.TENANT,
        "can_edit": _can_edit_provider(provider, actor),
    })


def _normalize_overrides(raw: Mapping[ModelCapability, bool] | Mapping[str, bool] | None) -> dict[str, bool]:
    return {ModelCapability(k).value: bool(v) for k, v in raw.items()} if raw else {}


def _merge_overrides(existing: Mapping[str, Any] | None, patch: Mapping[ModelCapability, bool | None] | Mapping[str, bool | None]) -> dict[str, bool]:
    """合并能力覆写：传空字典清空全部恢复原生；某键传 None 删除该项恢复原生。"""
    if not patch:
        return {}
    merged = {ModelCapability(k).value: bool(v) for k, v in (existing or {}).items() if v is not None}
    for k, v in patch.items():
        key = ModelCapability(k).value
        if v is None:
            merged.pop(key, None)
        else:
            merged[key] = bool(v)
    return merged


def _snapshot_provider(provider: ProviderConnection) -> ProviderConnection:
    return ProviderConnection(
        id=provider.id, tenant_id=provider.tenant_id, name=provider.name, name_key=provider.name_key,
        kind=provider.kind, base_url=provider.base_url, auth_type=provider.auth_type,
        auth_config=dict(provider.auth_config or {}), encrypted_credentials=provider.encrypted_credentials,
        has_api_key=provider.has_api_key, has_custom_headers=provider.has_custom_headers,
        connect_timeout_seconds=provider.connect_timeout_seconds, first_token_timeout_seconds=provider.first_token_timeout_seconds,
        stream_idle_timeout_seconds=provider.stream_idle_timeout_seconds, max_concurrency=provider.max_concurrency,
        remark=provider.remark, status=provider.status, creator_id=provider.creator_id,
        version=provider.version, is_deleted=provider.is_deleted,
    )


def _extract_agent_model_usage(agent: AgentConfig, target_ids: set[int]) -> dict[int, set[Literal["default", "summary", "fallback"]]]:
    usages: dict[int, set[Literal["default", "summary", "fallback"]]] = {}

    def _mark(raw_id: Any, field: Literal["default", "summary", "fallback"]) -> None:
        if type(raw_id) is int and raw_id in target_ids:
            usages.setdefault(raw_id, set()).add(field)

    sources: list[tuple[Any, Any, Any]] = [(agent.default_model_id, agent.summary_model_id, agent.fallback_model_ids)]
    if isinstance(snap := agent.published_snapshot, Mapping):
        sources.append((snap.get("default_model_id"), snap.get("summary_model_id"), snap.get("fallback_model_ids")))
    for d_id, s_id, fbs in sources:
        _mark(d_id, "default")
        _mark(s_id, "summary")
        if isinstance(fbs, list):
            for fid in fbs:
                _mark(fid, "fallback")
    return usages


async def _load_tenant_names_by_ids(db: AsyncSession, tenant_ids: Sequence[int]) -> dict[int, str]:
    unique_ids = sorted({int(tid) for tid in tenant_ids if tid is not None})
    tenant_table = Base.metadata.tables.get("yp_tenant")
    if not unique_ids or tenant_table is None:
        return {}
    rows = (await db.execute(select(tenant_table.c.id, tenant_table.c.name).where(tenant_table.c.id.in_(unique_ids), tenant_table.c.is_deleted == 0))).all()
    return {int(tid): str(name) for tid, name in rows}


async def _group_table_model_counts(
    db: AsyncSession, table_name: str, col_name: str, model_ids: list[int], filter_tenant_id: int | None,
) -> dict[int, int]:
    counts = {mid: 0 for mid in model_ids}
    table = Base.metadata.tables.get(table_name)
    if table is None:
        return counts
    col = table.c[col_name]
    conds = [table.c.is_deleted == 0, col.in_(model_ids)]
    if filter_tenant_id is not None:
        conds.append(table.c.tenant_id == int(filter_tenant_id))
    for mid, cnt in (await db.execute(select(col, func.count()).where(*conds).group_by(col))).all():
        if mid is not None:
            counts[int(mid)] = int(cnt or 0)
    return counts


async def _scan_references_for_models(
    db: AsyncSession, models: Sequence[ModelCatalog], *, cross_tenant: bool, filter_tenant_id: int | None = None,
) -> tuple[dict[int, ModelReferencesOut], dict[int, AgentConfig], dict[int, dict[int, set[Literal["default", "summary", "fallback"]]]]]:
    """批量扫描指定模型在 Agent（含 published_snapshot）、默认槽位、项目、空间与自动化中的全部引用。"""
    model_ids = [int(m.id) for m in models]
    if not model_ids:
        return {}, {}, {}
    target_set = set(model_ids)
    with _scope_ctx(cross_tenant, "model_reference_scan"):
        agent_stmt = select(AgentConfig).where(AgentConfig.is_deleted == 0)
        if filter_tenant_id is not None:
            agent_stmt = agent_stmt.where(AgentConfig.tenant_id == int(filter_tenant_id))
        agents_by_id: dict[int, AgentConfig] = {}
        model_agent_usages: dict[int, dict[int, set[Literal["default", "summary", "fallback"]]]] = {mid: {} for mid in model_ids}
        tenant_ids: set[int] = set()
        for agent in (await db.scalars(agent_stmt.order_by(AgentConfig.id.asc()))).all():
            if not (matched := _extract_agent_model_usage(agent, target_set)):
                continue
            agents_by_id[int(agent.id)] = agent
            if agent.tenant_id is not None:
                tenant_ids.add(int(agent.tenant_id))
            for mid, fields in matched.items():
                model_agent_usages[mid][int(agent.id)] = fields
        tenant_names = await _load_tenant_names_by_ids(db, list(tenant_ids))

        slot_stmt = select(ModelDefaultSlotBinding.model_id, ModelDefaultSlotBinding.slot).where(ModelDefaultSlotBinding.model_id.in_(model_ids))
        if filter_tenant_id is not None:
            slot_stmt = slot_stmt.where(ModelDefaultSlotBinding.tenant_id == int(filter_tenant_id))
        slots_by_model: dict[int, set[str]] = {mid: set() for mid in model_ids}
        for mid, slot_val in (await db.execute(slot_stmt)).all():
            slots_by_model.setdefault(int(mid), set()).add(str(slot_val))

        project_counts = await _group_table_model_counts(db, "yp_project", "default_model_id", model_ids, filter_tenant_id)
        automation_counts = await _group_table_model_counts(db, "yp_automation", "model_id", model_ids, filter_tenant_id)

        space_ids_by_model: dict[int, set[str]] = {mid: set() for mid in model_ids}
        if (space_table := Base.metadata.tables.get("yp_collab_space")) is not None:
            s_conds = [space_table.c.is_deleted == 0, or_(space_table.c.default_model_id.in_(model_ids), space_table.c.router_model_id.in_(model_ids))]
            if filter_tenant_id is not None:
                s_conds.append(space_table.c.tenant_id == int(filter_tenant_id))
            rows = (await db.execute(
                select(space_table.c.id, space_table.c.default_model_id, space_table.c.router_model_id).where(*s_conds)
            )).all()
            for sid, dmid, rmid in rows:
                if dmid in target_set:
                    space_ids_by_model[int(dmid)].add(str(sid))
                if rmid in target_set:
                    space_ids_by_model[int(rmid)].add(str(sid))

        refs_by_model: dict[int, ModelReferencesOut] = {}
        for mid in model_ids:
            agent_refs: list[ModelAgentReferenceOut] = []
            for aid, used_fields in sorted(model_agent_usages[mid].items()):
                ag = agents_by_id[aid]
                tid = ag.tenant_id
                agent_refs.append(
                    ModelAgentReferenceOut(
                        agent_id=aid, name=ag.name, owner_id=int(ag.owner_id),
                        tenant_id=int(tid) if tid is not None else None,
                        tenant_name=tenant_names.get(int(tid)) if tid is not None else None,
                        usage_fields=[f for f in _USAGE_FIELD_ORDER if f in used_fields],
                    )
                )
            refs_by_model[mid] = ModelReferencesOut(
                model_id=mid, total_agents=len(agent_refs), agents=agent_refs,
                default_slots=[s for s in ModelDefaultSlot if s.value in slots_by_model.get(mid, set())],
                project_count=project_counts[mid], space_count=len(space_ids_by_model[mid]), automation_count=automation_counts[mid],
            )
        return refs_by_model, agents_by_id, model_agent_usages


async def _load_platform_granted_tenants_for_model(db: AsyncSession, model_id: int, tenant_ids: Sequence[int]) -> set[int]:
    unique_tids = sorted({int(t) for t in tenant_ids if t is not None})
    grant_table = Base.metadata.tables.get("yp_resource_grant")
    if not unique_tids or grant_table is None:
        return set()
    now = shanghai_now(naive=True)
    rows = (await db.execute(
        select(grant_table.c.grantee_type, grant_table.c.grantee_id).where(
            grant_table.c.tenant_id.is_(None), grant_table.c.resource_type == ResourceType.MODEL.value,
            grant_table.c.resource_id == int(model_id), grant_table.c.is_deleted == 0,
            or_(grant_table.c.expires_at.is_(None), grant_table.c.expires_at > now),
            or_(
                and_(grant_table.c.grantee_type == GranteeType.PLATFORM_ALL.value, grant_table.c.grantee_id == "*"),
                and_(grant_table.c.grantee_type == GranteeType.TENANT.value, grant_table.c.grantee_id.in_([str(t) for t in unique_tids])),
            ),
        )
    )).all()
    granted: set[int] = set()
    for gtype, gid in rows:
        if str(gtype) == GranteeType.PLATFORM_ALL.value and str(gid) == "*":
            return set(unique_tids)
        if str(gtype) == GranteeType.TENANT.value and str(gid).isdecimal():
            granted.add(int(gid))
    return granted


def _rewrite_fallback_ids(raw_list: Any, *, src_id: int, replacement_id: int | None, current_default_id: int | None) -> tuple[list[int], bool]:
    if not isinstance(raw_list, list):
        return [], False
    changed, rebuilt, seen = False, [], set()
    for item in raw_list:
        if type(item) is not int:
            continue
        if item == src_id:
            changed = True
            cand = replacement_id if (replacement_id is not None and replacement_id != current_default_id) else None
        else:
            cand = item
        if cand is not None and cand not in seen:
            rebuilt.append(cand)
            seen.add(cand)
    return rebuilt, changed


def _rewrite_model_ref_mapping(mapping: dict[str, Any], *, src_id: int, rep_id: int | None) -> bool:
    changed = False
    for field in ("default_model_id", "summary_model_id"):
        if mapping.get(field) == src_id:
            mapping[field] = rep_id
            changed = True
    if "fallback_model_ids" in mapping:
        new_fb, fb_changed = _rewrite_fallback_ids(
            mapping.get("fallback_model_ids"), src_id=src_id, replacement_id=rep_id,
            current_default_id=mapping.get("default_model_id"),
        )
        if fb_changed:
            mapping["fallback_model_ids"] = new_fb
            changed = True
    return changed


async def _collect_table_ref_tenants(db: AsyncSession, table_name: str, cols: tuple[str, ...], sid: int, src_tenant_id: int | None) -> set[int]:
    if (table := Base.metadata.tables.get(table_name)) is None:
        return set()
    col_cond = or_(*(table.c[c] == sid for c in cols)) if len(cols) > 1 else (table.c[cols[0]] == sid)
    conds = [table.c.is_deleted == 0, col_cond]
    if src_tenant_id is not None:
        conds.append(table.c.tenant_id == int(src_tenant_id))
    return {int(t) for t in (await db.scalars(select(table.c.tenant_id).distinct().where(*conds))).all() if t is not None}


async def _update_table_model_refs(
    db: AsyncSession, table_name: str, col_name: str, sid: int, rep_id: int | None, src_tenant_id: int | None, now: Any,
) -> set[str]:
    if (table := Base.metadata.tables.get(table_name)) is None:
        return set()
    conds = [table.c.is_deleted == 0, table.c[col_name] == sid]
    if src_tenant_id is not None:
        conds.append(table.c.tenant_id == int(src_tenant_id))
    ids = [str(rid) for rid in (await db.scalars(select(table.c.id).where(*conds))).all()]
    if ids:
        await db.execute(update(table).where(table.c.id.in_(ids)).values({col_name: rep_id, "version": table.c.version + 1, "update_time": now}))
    return set(ids)


async def _migrate_models_in_tx(
    db: AsyncSession, source_models: Sequence[ModelCatalog], *, excluded_model_ids: set[int],
    migrations_by_model_id: Mapping[int, ModelMigrationIn], agents_by_id: Mapping[int, AgentConfig],
    model_agent_usages: Mapping[int, Mapping[int, set[Literal["default", "summary", "fallback"]]]],
    actor: RequestActorContext | None, actor_id: int,
) -> tuple[int, int, int, int, int]:
    """在当前事务中原子校验并执行模型引用迁移（Agent 主列+快照、槽位、项目、空间、自动化）。"""
    src_list = list(source_models)
    if not src_list:
        return 0, 0, 0, 0, 0
    src_by_id = {int(m.id): m for m in src_list}
    _REF_TABLES = (("yp_project", ("default_model_id",)), ("yp_collab_space", ("default_model_id", "router_model_id")), ("yp_automation", ("model_id",)))

    with _scope_ctx(any(m.tenant_id is None for m in src_list), "atomic_model_migration"):
        global_targets: dict[int, int | None] = {}
        agent_targets: dict[tuple[int, int], int | None] = {}
        target_tenants: dict[tuple[int, int], set[int]] = {}
        target_inherit: dict[tuple[int, int], bool] = {}

        for src in src_list:
            sid = int(src.id)
            mig = migrations_by_model_id.get(sid) or ModelMigrationIn(mode="follow_conversation")
            global_tid = mig.target_model_id if mig.mode == "replace" else None
            global_targets[sid] = global_tid
            ref_agents = model_agent_usages.get(sid, {})
            if mig.mode == "replace" and global_tid is None:
                if any(aid not in mig.agent_overrides for aid in ref_agents) or (not ref_agents and not mig.agent_overrides):
                    raise CustomException(
                        status_code=422, error_code="VALIDATION_ERROR",
                        detail="replace 迁移模式必须指定 target_model_id 或为全部受影响智能体提供 agent_overrides",
                    )
            for aid in ref_agents:
                rep_id = mig.agent_overrides.get(aid, global_tid)
                agent_targets[(sid, aid)] = rep_id
                if rep_id is not None:
                    pair = (sid, int(rep_id))
                    target_tenants.setdefault(pair, set())
                    if (ag_tid := agents_by_id[aid].tenant_id) is not None:
                        target_tenants[pair].add(int(ag_tid))
                    target_inherit[pair] = target_inherit.get(pair, False) or bool(mig.inherit_tenant_grants)
            if global_tid is not None:
                pair = (sid, int(global_tid))
                target_tenants.setdefault(pair, set())
                target_inherit[pair] = target_inherit.get(pair, False) or bool(mig.inherit_tenant_grants)
                for tbl, cols in _REF_TABLES:
                    target_tenants[pair].update(await _collect_table_ref_tenants(db, tbl, cols, sid, src.tenant_id))

        loaded_targets: dict[int, ModelCatalog] = {}
        for (sid, tid), affected_tids in target_tenants.items():
            if tid in excluded_model_ids:
                raise CustomException(status_code=409, error_code="INVALID_MIGRATION_TARGET", detail="迁移目标模型不能是当前待停用或待删除的模型")
            if tid not in loaded_targets:
                tgt = await db.get(ModelCatalog, tid)
                if tgt is None or tgt.is_deleted != 0:
                    raise CustomException(status_code=404, error_code="NOT_FOUND", detail=f"迁移目标模型 #{tid} 不存在")
                tgt_prov = await db.get(ProviderConnection, tgt.provider_id)
                if tgt.status != 1 or tgt_prov is None or tgt_prov.is_deleted != 0 or tgt_prov.status != 1:
                    raise CustomException(status_code=409, error_code="INVALID_MIGRATION_TARGET", detail=f"迁移目标模型 #{tid} 或其所属通道未启用")
                if notice := model_availability_notice(tgt):
                    raise CustomException(status_code=409, error_code="INVALID_MIGRATION_TARGET", detail=f"迁移目标模型 #{tid} 存在访问故障：{notice}")
                loaded_targets[tid] = tgt
            src_model, tgt_model = src_by_id[sid], loaded_targets[tid]
            if ModelKind(tgt_model.model_kind) != ModelKind(src_model.model_kind):
                raise CustomException(status_code=409, error_code="MODEL_KIND_MISMATCH", detail=f"迁移目标模型 #{tid} 的模态类别必须与原模型一致")
            if src_model.tenant_id is not None:
                if tgt_model.tenant_id is not None and int(tgt_model.tenant_id) != int(src_model.tenant_id):
                    raise CustomException(status_code=409, error_code="INVALID_MIGRATION_TARGET", detail="迁移目标模型不属于当前租户")
                if tgt_model.tenant_id is None:
                    granted = await _load_platform_granted_tenants_for_model(db, tid, [int(src_model.tenant_id)])
                    if int(src_model.tenant_id) not in granted:
                        raise CustomException(
                            status_code=409, error_code="TARGET_MODEL_MISSING_TENANT_GRANT",
                            detail="当前租户尚未获得目标平台模型的使用授权",
                            data={"target_model_id": tid, "missing_tenant_ids": [int(src_model.tenant_id)]},
                        )
            elif tgt_model.tenant_id is not None:
                if foreign := sorted(t for t in affected_tids if t != int(tgt_model.tenant_id)):
                    raise CustomException(
                        status_code=409, error_code="INVALID_MIGRATION_TARGET",
                        detail="跨租户引用的平台模型不能统一替换为单一租户私有模型", data={"target_model_id": tid, "missing_tenant_ids": foreign},
                    )
            elif affected_tids:
                missing = sorted(affected_tids - await _load_platform_granted_tenants_for_model(db, tid, sorted(affected_tids)))
                if missing:
                    if not (target_inherit.get((sid, tid), False) and (actor is None or actor.is_platform_admin)):
                        raise CustomException(
                            status_code=409, error_code="TARGET_MODEL_MISSING_TENANT_GRANT",
                            detail="目标平台模型尚未授权给所有受影响租户；请先授权或开启 inherit_tenant_grants",
                            data={"target_model_id": tid, "missing_tenant_ids": missing},
                        )
                    for missing_tid in missing:
                        await upsert_resource_grant(
                            db, tenant_id=None, resource_type=ResourceType.MODEL, resource_id=tid,
                            grantee_type=GranteeType.TENANT, grantee_id=str(missing_tid),
                            access_level=GrantAccessLevel.USE, granted_by_user_id=actor_id, skip_validators=True,
                        )

        mutated_agents: set[int] = set()
        for (sid, aid), rep_id in agent_targets.items():
            agent, changed = agents_by_id[aid], False
            if agent.default_model_id == sid:
                agent.default_model_id, changed = rep_id, True
            if agent.summary_model_id == sid:
                agent.summary_model_id, changed = rep_id, True
            new_fb, fb_changed = _rewrite_fallback_ids(agent.fallback_model_ids, src_id=sid, replacement_id=rep_id, current_default_id=agent.default_model_id)
            if fb_changed:
                agent.fallback_model_ids, changed = new_fb, True
            if isinstance(agent.published_snapshot, Mapping):
                snap = dict(agent.published_snapshot)
                if _rewrite_model_ref_mapping(snap, src_id=sid, rep_id=rep_id):
                    agent.published_snapshot, changed = snap, True
            if changed:
                mutated_agents.add(aid)
        for aid in mutated_agents:
            agents_by_id[aid].version += 1

        now, cleared_slots = shanghai_now(naive=True), 0
        updated_projects, updated_spaces, updated_autos = set(), set(), set()
        for src in src_list:
            sid, rep_id = int(src.id), global_targets.get(int(src.id))
            slot_conds = [ModelDefaultSlotBinding.model_id == sid]
            if src.tenant_id is not None:
                slot_conds.append(ModelDefaultSlotBinding.tenant_id == int(src.tenant_id))
            if (cnt := int(await db.scalar(select(func.count()).select_from(ModelDefaultSlotBinding).where(*slot_conds)) or 0)) > 0:
                await db.execute(delete(ModelDefaultSlotBinding).where(*slot_conds))
                cleared_slots += cnt
            updated_projects.update(await _update_table_model_refs(db, "yp_project", "default_model_id", sid, rep_id, src.tenant_id, now))
            updated_spaces.update(await _update_table_model_refs(db, "yp_collab_space", "default_model_id", sid, rep_id, src.tenant_id, now))
            updated_spaces.update(await _update_table_model_refs(db, "yp_collab_space", "router_model_id", sid, rep_id, src.tenant_id, now))
            updated_autos.update(await _update_table_model_refs(db, "yp_automation", "model_id", sid, rep_id, src.tenant_id, now))
        await db.flush()
        return len(mutated_agents), cleared_slots, len(updated_projects), len(updated_spaces), len(updated_autos)


def _apply_provider_credentials(provider: ProviderConnection, body: ProviderCreateIn | ProviderUpdateIn) -> bool:
    fields = body.model_fields_set
    if not (fields & {*_SECRET_KEYS, "custom_headers"}):
        return False
    current = decrypt_provider_credentials(provider.encrypted_credentials)
    updated: dict[str, Any] = {k: current[k] for k in _SECRET_KEYS}
    updated["secret_headers"] = dict(current["secret_headers"])
    for key in _SECRET_KEYS:
        if key in fields:
            raw_val = getattr(body, key)
            updated[key] = raw_val.get_secret_value().strip() if isinstance(raw_val, SecretStr) else None
    if "custom_headers" in fields:
        headers = {str(n): v.get_secret_value() for n, v in (body.custom_headers or {}).items()}
        validate_headers(headers)
        updated["secret_headers"] = headers
    if updated == current:
        return False
    provider.encrypted_credentials = encrypt_provider_credentials(updated)
    provider.has_api_key = bool(updated["api_key"] or updated["access_key"] or updated["client_secret"])
    provider.has_custom_headers = bool(updated["secret_headers"])
    return True


def _validate_auth_config(auth_config: dict[str, Any]) -> dict[str, Any]:
    cleaned = dict(auth_config or {})
    if (static := cleaned.get("static_headers")) is not None:
        if not isinstance(static, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in static.items()):
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="static_headers 须为字符串键值对象")
        validate_headers(static)
    if (pt := cleaned.get("passthrough_headers")) is not None:
        if not isinstance(pt, dict) or any(not isinstance(k, str) or v not in _PASSTHROUGH_SOURCES for k, v in pt.items()):
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="passthrough_headers 仅支持映射到受控上下文字段")
        validate_headers({k: "sample" for k in pt})
    return cleaned


def _infer_auth_type(body: ProviderCreateIn) -> ProviderAuthType:
    if body.auth_type is not None:
        return body.auth_type
    if body.access_key or body.secret_key:
        return ProviderAuthType.HMAC_AK_SK
    if body.client_id or body.client_secret:
        return ProviderAuthType.OAUTH2_CLIENT_CREDENTIALS
    return ProviderAuthType.BEARER if body.api_key else (ProviderAuthType.STATIC_HEADERS if body.custom_headers else ProviderAuthType.NONE)


async def create_provider(db: AsyncSession, actor_id: int, body: ProviderCreateIn, *, actor: RequestActorContext | None = None) -> ProviderOut:
    is_platform = body.scope == AssetOwnerScope.PLATFORM
    if is_platform and (actor is None or not actor.is_platform_admin):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可创建平台级推理通道")
    name = body.name.strip()
    provider = ProviderConnection(
        tenant_id=None if is_platform else (actor.tenant_id if actor is not None else None),
        name=name, name_key=name.lower(), kind=body.kind, base_url=validate_base_url(body.base_url),
        auth_type=_infer_auth_type(body), auth_config=_validate_auth_config(body.auth_config),
        connect_timeout_seconds=body.connect_timeout_seconds, first_token_timeout_seconds=body.first_token_timeout_seconds,
        stream_idle_timeout_seconds=body.stream_idle_timeout_seconds, max_concurrency=body.max_concurrency,
        remark=body.remark, status=body.status, version=1, is_deleted=0, creator_id=actor_id,
    )
    _apply_provider_credentials(provider, body)
    db.add(provider)
    with _scope_ctx(is_platform, "create_platform_provider"):
        await flush_catalog(db)
        audit(db, "provider.created", actor_id=actor_id, target_id=provider.id, **({"tenant_id": None} if is_platform else {}))
        await commit_catalog(db)
        await db.refresh(provider)
    return _serialize_provider(provider, actor=actor)


async def list_providers(
    db: AsyncSession, *, page: int = 1, page_size: int = 20,
    kind: ProviderKind | None = None, status: int | None = None, actor: RequestActorContext | None = None,
) -> ProviderPageOut:
    conds = [ProviderConnection.is_deleted == 0]
    if kind is not None:
        conds.append(ProviderConnection.kind == kind)
    if status is not None:
        conds.append(ProviderConnection.status == status)
    total = await db.scalar(select(func.count()).select_from(ProviderConnection).where(*conds))
    rows = (await db.scalars(select(ProviderConnection).where(*conds).order_by(ProviderConnection.id).offset((page - 1) * page_size).limit(page_size))).all()
    return ProviderPageOut(items=[_serialize_provider(r, actor=actor) for r in rows], total=int(total or 0), page=page, page_size=page_size)


async def get_provider_detail(db: AsyncSession, provider_id: int, *, actor: RequestActorContext | None = None) -> ProviderOut:
    return _serialize_provider(await get_provider_or_404(db, provider_id), actor=actor)


async def get_provider_references(db: AsyncSession, provider_id: int, *, actor: RequestActorContext | None = None) -> ProviderReferencesOut:
    provider = await get_provider_or_404(db, provider_id)
    models = await _active_provider_models(db, provider.id)
    cross = provider.tenant_id is None and (actor is None or actor.is_platform_admin)
    filter_tid = (
        int(provider.tenant_id) if provider.tenant_id is not None
        else (int(actor.tenant_id) if actor is not None and not actor.is_platform_admin else None)
    )
    refs_by_model, agents_by_id, _ = await _scan_references_for_models(db, models, cross_tenant=cross, filter_tenant_id=filter_tid)
    return _provider_refs_out(provider.id, models, refs_by_model, agents_by_id)


def register_provider_invalidation_broadcaster(broadcaster: ProviderInvalidationBroadcaster | None) -> None:
    _PROVIDER_INVALIDATION_BROADCASTER.set(broadcaster)


async def _invalidate_and_broadcast_provider(
    provider_id: int, *, abort_active: bool, reason: str, revoked_version: int | None = None, redis_enabled: bool = False,
) -> None:
    await get_provider_client_pool().invalidate_async(provider_id, abort_active=abort_active, reason=reason, revoked_version=revoked_version)
    if (broadcaster := _PROVIDER_INVALIDATION_BROADCASTER.get()) is not None:
        with suppress(Exception):
            await broadcaster(provider_id=provider_id, abort_active=abort_active, reason=reason, revoked_version=revoked_version, redis_enabled=redis_enabled)


async def update_provider(
    db: AsyncSession, provider_id: int, actor_id: int, body: ProviderUpdateIn, *,
    expected_version: int, actor: RequestActorContext | None = None, redis_enabled: bool = False,
) -> ProviderOut:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    _require_version(provider, expected_version, "推理通道")
    fields, prev_identity = body.model_fields_set, (provider.base_url, provider.kind)

    for name in _PROVIDER_MUTABLE_FIELDS:
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in _PROVIDER_REQ_FIELDS and value is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="必填字段不能为空")
        if name == "name":
            value = value.strip()
            provider.name_key = value.lower()
        setattr(provider, name, value)
    if "base_url" in fields:
        if body.base_url is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="接口地址不能为空")
        provider.base_url = validate_base_url(body.base_url)
    if "auth_config" in fields:
        if body.auth_config is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="认证配置不能为 null")
        provider.auth_config = _validate_auth_config(body.auth_config)

    creds_changed = _apply_provider_credentials(provider, body)
    endpoint_changed = prev_identity != (provider.base_url, provider.kind)
    affected_models = await _active_provider_models(db, provider.id)
    affected_ids = [int(m.id) for m in affected_models]
    if "status" in fields and body.status == 0 and affected_models:
        refs, agents, _ = await _scan_references_for_models(
            db, affected_models, cross_tenant=provider.tenant_id is None,
            filter_tenant_id=int(provider.tenant_id) if provider.tenant_id is not None else None,
        )
        if agents:
            raise CustomException(
                status_code=409, error_code="PROVIDER_IN_USE",
                detail="通道下模型仍被 Agent 引用（默认、摘要或备选模型），请使用停用迁移接口或先更换后再停用",
                data=_provider_refs_out(provider.id, affected_models, refs, agents).model_dump(mode="json"),
            )

    provider.version += 1
    with _scope_ctx(provider.tenant_id is None, "update_platform_provider"):
        await flush_catalog(db)
        if affected_ids and endpoint_changed:
            await db.execute(
                update(ModelCatalog).where(ModelCatalog.id.in_(affected_ids)).values(
                    probe_status=ModelProbeStatus.IDLE.value, availability_failure=None, availability_checked_at=None,
                )
            )
        elif affected_ids and creds_changed:
            await db.execute(
                update(ModelCatalog)
                .where(ModelCatalog.id.in_(affected_ids), ModelCatalog.availability_failure.in_(("model_authentication", "model_access_denied")))
                .values(availability_failure=None, availability_checked_at=None)
            )
        audit(db, "provider.updated", actor_id=actor_id, target_id=provider.id, tenant_id=provider.tenant_id)
        await commit_catalog(db)
        await db.refresh(provider)

    abort_active = bool(creds_changed or provider.status == 0)
    await _invalidate_and_broadcast_provider(
        provider.id, abort_active=abort_active, reason="credentials_revoked" if abort_active else "config_changed",
        revoked_version=int(provider.version) if provider.status == 0 else max(0, int(provider.version) - 1), redis_enabled=redis_enabled,
    )
    return _serialize_provider(provider, actor=actor)


async def deactivate_provider(
    db: AsyncSession, provider_id: int, actor_id: int, body: ProviderDeactivateIn | None = None, *,
    expected_version: int, actor: RequestActorContext | None = None, redis_enabled: bool = False,
) -> ProviderDeactivateOut:
    """单事务原子迁移全部通道下模型引用并停用供应商连接。"""
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    _require_version(provider, expected_version, "推理通道")
    models = await _active_provider_models(db, provider.id)
    model_ids = [int(m.id) for m in models]
    refs, agents, usages = await _scan_references_for_models(
        db, models, cross_tenant=provider.tenant_id is None,
        filter_tenant_id=int(provider.tenant_id) if provider.tenant_id is not None else None,
    )
    migrations: dict[int, ModelMigrationIn] = {}
    for m in models:
        mid = int(m.id)
        policy = (body.per_model.get(mid) or body.migration) if body is not None else None
        if policy is None and refs[mid].total_agents > 0:
            raise CustomException(
                status_code=409, error_code="PROVIDER_IN_USE", detail="通道下存在被 Agent 引用的模型且未提供迁移策略",
                data=_provider_refs_out(provider.id, models, refs, agents).model_dump(mode="json"),
            )
        if policy is not None:
            migrations[mid] = policy
    counts = await _migrate_models_in_tx(
        db, models, excluded_model_ids=set(model_ids), migrations_by_model_id=migrations,
        agents_by_id=agents, model_agent_usages=usages, actor=actor, actor_id=actor_id,
    )
    provider.status, provider.version = 0, provider.version + 1
    with _scope_ctx(provider.tenant_id is None, "deactivate_platform_provider"):
        audit(db, "provider.deactivated", actor_id=actor_id, target_id=provider.id, **({"tenant_id": None} if provider.tenant_id is None else {}))
        await commit_catalog(db)
    await _invalidate_and_broadcast_provider(
        provider.id, abort_active=True, reason="provider_deactivated",
        revoked_version=int(provider.version), redis_enabled=redis_enabled,
    )
    return ProviderDeactivateOut(
        provider_id=provider.id, status=0, migrated_agents=counts[0], cleared_slots=counts[1],
        updated_projects=counts[2], updated_spaces=counts[3], updated_automations=counts[4],
    )


async def delete_provider(
    db: AsyncSession, provider_id: int, actor_id: int, *, expected_version: int,
    actor: RequestActorContext | None = None, redis_enabled: bool = False,
) -> None:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    _require_version(provider, expected_version, "推理通道")
    if await db.scalar(select(ModelCatalog.id).where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0).limit(1)) is not None:
        raise CustomException(status_code=409, error_code="PROVIDER_IN_USE", detail="该连接仍关联模型，不能删除")
    provider.is_deleted, provider.status, provider.version = provider.id, 0, provider.version + 1
    provider.name_key = f"deleted_{provider.id}_{provider.name_key}"[:128]
    with _scope_ctx(provider.tenant_id is None, "delete_platform_provider"):
        audit(db, "provider.deleted", actor_id=actor_id, target_id=provider.id, **({"tenant_id": None} if provider.tenant_id is None else {}))
        await db.commit()
    await _invalidate_and_broadcast_provider(
        provider.id, abort_active=True, reason="provider_deleted",
        revoked_version=int(provider.version), redis_enabled=redis_enabled,
    )


async def _probe_and_sync_windows(
    db: AsyncSession, provider_id: int, actor: RequestActorContext | None, *, models_only_from_probe: bool,
) -> tuple[ConnectionTestOut, set[str]]:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    snap = _snapshot_provider(provider)
    await db.rollback()
    result = await probe_provider(snap)
    keys = result.models if models_only_from_probe else list(result.model_context_windows.keys())
    existing_ids: set[str] = set()
    dirty = False
    if keys:
        stmt = select(ModelCatalog).where(
            ModelCatalog.provider_id == provider_id, ModelCatalog.external_id.in_(keys), ModelCatalog.is_deleted == 0,
        )
        for row in (await db.scalars(stmt)).all():
            existing_ids.add(row.external_id)
            if (cw := result.model_context_windows.get(row.external_id)) is not None and cw > 0 and row.probed_context_window != cw:
                row.probed_context_window, dirty = cw, True
    if models_only_from_probe and dirty:
        await db.commit()
    return result, existing_ids


async def test_provider_connection(db: AsyncSession, provider_id: int, actor_id: int, *, actor: RequestActorContext | None = None) -> ConnectionTestOut:
    result, _ = await _probe_and_sync_windows(db, provider_id, actor, models_only_from_probe=False)
    audit(db, "provider.tested", actor_id=actor_id, target_id=provider_id)
    await db.commit()
    return result


async def discover_provider_models(db: AsyncSession, provider_id: int, *, actor: RequestActorContext | None = None) -> ModelDiscoveryOut:
    probe, existing_ids = await _probe_and_sync_windows(db, provider_id, actor, models_only_from_probe=True)
    return ModelDiscoveryOut(
        available=probe.available, latency_ms=probe.latency_ms, upstream_status_code=probe.upstream_status_code,
        model_count=probe.model_count, failure=probe.failure,
        models=[
            DiscoveredModelOut(
                external_id=mid, display_name=probe.model_names.get(mid, mid)[:128],
                inferred_kind=infer_model_kind(mid), detected_context_window=probe.model_context_windows.get(mid),
                already_added=mid in existing_ids,
            )
            for mid in probe.models
        ],
    )


def search_standard_models(*, q: str | None = None, provider_id: str | None = None, limit: int = 50) -> list[StandardModelOut]:
    return [
        StandardModelOut(
            canonical_id=s.canonical_id, provider_id=s.provider_id, model_id=s.model_id,
            display_name=s.display_name, context_window=s.context_window,
        )
        for s in list_standard_models(q=q, provider_id=provider_id, limit=limit)
    ]


def _validate_standard_model_or_422(raw: str | None) -> str | None:
    try:
        return normalize_standard_model_id(raw)
    except ValueError as exc:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail=str(exc)) from None


async def _load_pending_model_ticket_ids(db: AsyncSession, model_ids: Sequence[int], *, tenant_id: int | None = None) -> dict[int, str]:
    unique_ids = [int(mid) for mid in dict.fromkeys(model_ids) if mid]
    ticket_table = Base.metadata.tables.get("yp_approval_ticket")
    if not unique_ids or ticket_table is None:
        return {}
    conds = [
        ticket_table.c.resource_type == ResourceType.MODEL.value, ticket_table.c.resource_id.in_(unique_ids),
        ticket_table.c.state == ApprovalTicketState.PENDING.value, ticket_table.c.is_deleted == 0,
    ]
    if tenant_id is not None:
        conds.append(ticket_table.c.tenant_id == int(tenant_id))
    pending: dict[int, str] = {}
    rows = (await db.execute(
        select(ticket_table.c.resource_id, ticket_table.c.id).where(*conds)
        .order_by(ticket_table.c.create_time.desc(), ticket_table.c.id.desc())
    )).all()
    for rid, tid in rows:
        pending.setdefault(int(rid), str(tid))
    return pending


async def _serialize_models_batch(
    db: AsyncSession, models: Sequence[ModelCatalog], *, eligibility_map: dict[int, tuple[bool, Any, str | None]] | None = None,
    actor: RequestActorContext | None = None,
) -> list[ModelOut]:
    model_list = list(models)
    if not model_list:
        return []
    ids = [int(m.id) for m in model_list]
    provider_ids = sorted({int(m.provider_id) for m in model_list if m.provider_id})
    providers_by_id = {
        int(p.id): p
        for p in (await db.scalars(
            select(ProviderConnection).where(ProviderConnection.id.in_(provider_ids), ProviderConnection.is_deleted == 0)
        )).all()
    } if provider_ids else {}
    slots_map = await load_default_slots_by_model(db, ids)
    share_map = await compute_share_scopes(db, resource_type=ResourceType.MODEL, resource_ids=ids)
    resolved_tid, _ = await resolve_grant_principal_context(db, actor=actor)
    pending_tickets = await _load_pending_model_ticket_ids(db, ids, tenant_id=resolved_tid)

    results: list[ModelOut] = []
    for m in model_list:
        prov = providers_by_id.get(int(m.provider_id))
        prov_kind = prov.kind if prov is not None else ProviderKind.OPENAI_CHAT
        elig = eligibility_map.get(int(m.id)) if eligibility_map is not None else None
        eff = [ModelCapability(c) for c in effective_capabilities(m, provider_kind=prov_kind)]
        published_ver = int(m.published_version) if m.published_version is not None else None
        has_unpublished = bool(published_ver is not None and int(m.version) > published_ver)
        pending_tid = pending_tickets.get(int(m.id))
        publish_status = (
            AssetPublishStatus.PENDING_APPROVAL if pending_tid is not None
            else AssetPublishStatus.DRAFT if published_ver is None
            else AssetPublishStatus.PUBLISHED_WITH_DRAFT if has_unpublished
            else AssetPublishStatus.PUBLISHED
        )
        if actor is None:
            can_edit = can_grant = can_publish = False
        elif m.tenant_id is None:
            can_edit = actor.is_platform_admin
            can_grant = can_publish = actor.is_platform_admin or actor.has_permission(PermissionCode.MODEL_GRANT)
        else:
            same = int(m.tenant_id) == int(actor.tenant_id)
            can_edit = actor.is_platform_admin or (same and actor.has_permission(PermissionCode.PROVIDER_MANAGE))
            can_grant = actor.is_platform_admin or (same and actor.has_permission(PermissionCode.MODEL_GRANT))
            can_publish = can_edit or can_grant
        results.append(ModelOut(
            id=m.id, provider_id=m.provider_id, provider_name=prov.name if prov is not None else None,
            external_id=m.external_id, display_name=m.display_name, model_kind=ModelKind(m.model_kind),
            native_capabilities=[ModelCapability(c) for c in native_capabilities(m, provider_kind=prov_kind)],
            capability_overrides={ModelCapability(k): bool(v) for k, v in (m.capability_overrides or {}).items()},
            effective_capabilities=eff, capabilities_verified=m.probe_status == ModelProbeStatus.VERIFIED.value,
            probe_status=ModelProbeStatus(m.probe_status or ModelProbeStatus.IDLE.value),
            availability_failure=m.availability_failure, availability_checked_at=m.availability_checked_at,
            context_window=m.context_window, probed_context_window=getattr(m, "probed_context_window", None),
            standard_model=m.standard_model,
            effective_context_window=resolve_effective_context_window(
                explicit_context_window=m.context_window, probed_context_window=getattr(m, "probed_context_window", None),
                standard_model=m.standard_model, external_id=m.external_id,
            ),
            max_output_tokens=m.max_output_tokens, embedding_dimensions=m.embedding_dimensions,
            dialect_config=dict(m.dialect_config or {}),
            supports_reasoning_effort=supports_reasoning_effort(
                resolve_dialect(m.dialect_config), provider_kind=prov_kind,
                external_id=m.external_id, has_reasoning=(ModelCapability.REASONING in eff),
            ),
            default_slots=slots_map.get(int(m.id), []),
            selectable=elig[0] if elig is not None else None, reason=elig[1] if elig is not None else None,
            notice=elig[2] if elig is not None else model_availability_notice(m),
            status=m.status, creator_id=m.creator_id,
            owner_scope=AssetOwnerScope.PLATFORM if m.tenant_id is None else AssetOwnerScope.TENANT,
            publish_status=publish_status, published_version=published_ver, has_unpublished_changes=has_unpublished,
            pending_ticket_id=pending_tid, share_scope=share_map.get(int(m.id), ("private", "private"))[1],
            can_edit=can_edit, can_publish=can_publish, can_grant=can_grant,
            version=m.version, created_at=m.create_time, updated_at=m.update_time,
        ))
    return results


def _build_model_row(
    *, tenant_id: int | None, provider_id: int, actor_id: int, external_id: str, display_name: str,
    model_kind: ModelKind, capability_overrides: Any, context_window: int | None, standard_model: str | None,
    max_output_tokens: int | None, embedding_dimensions: int | None, dialect_config: Mapping[str, Any] | None, status: int,
) -> ModelCatalog:
    return ModelCatalog(
        tenant_id=tenant_id, provider_id=provider_id, external_id=external_id, display_name=display_name,
        model_kind=model_kind, capability_overrides=_normalize_overrides(capability_overrides),
        probe_status=ModelProbeStatus.IDLE.value, context_window=context_window,
        standard_model=_validate_standard_model_or_422(standard_model), max_output_tokens=max_output_tokens,
        embedding_dimensions=embedding_dimensions, dialect_config=dict(dialect_config or {}),
        status=status, version=1, is_deleted=0, creator_id=actor_id,
    )


async def create_model(db: AsyncSession, actor_id: int, body: ModelCreateIn, *, actor: RequestActorContext | None = None) -> ModelOut:
    provider = await get_provider_or_404(db, body.provider_id)
    is_platform = body.scope == AssetOwnerScope.PLATFORM
    if is_platform:
        if actor is None or not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可创建平台级模型")
        if provider.tenant_id is not None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="平台级模型必须归属于平台级推理通道")
    elif provider.tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="租户管理员不能在平台级通道下创建模型")
    model = _build_model_row(
        tenant_id=None if is_platform else (actor.tenant_id if actor is not None else provider.tenant_id),
        provider_id=provider.id, actor_id=actor_id, external_id=body.external_id.strip(), display_name=body.display_name.strip(),
        model_kind=body.model_kind, capability_overrides=body.capability_overrides, context_window=body.context_window,
        standard_model=body.standard_model, max_output_tokens=body.max_output_tokens,
        embedding_dimensions=body.embedding_dimensions, dialect_config=body.dialect_config, status=body.status,
    )
    db.add(model)
    with _scope_ctx(is_platform, "create_platform_model"):
        await flush_catalog(db)
        audit(db, "model.created", actor_id=actor_id, target_id=model.id, **({"tenant_id": None} if is_platform else {}))
        await commit_catalog(db)
        await db.refresh(model)
    return (await _serialize_models_batch(db, [model], actor=actor))[0]


async def import_models(db: AsyncSession, actor_id: int, body: ModelImportIn, *, actor: RequestActorContext | None = None) -> ModelImportOut:
    provider = await get_provider_or_404(db, body.provider_id)
    is_platform = provider.tenant_id is None
    if is_platform and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可向平台级通道批量导入模型")
    external_ids = [item.external_id for item in body.models]
    if len(external_ids) != len(set(external_ids)):
        raise CustomException(status_code=422, error_code="DUPLICATE_EXTERNAL_ID", detail="请求中包含重复模型 ID")
    existing = set(await db.scalars(
        select(ModelCatalog.external_id).where(
            ModelCatalog.provider_id == body.provider_id, ModelCatalog.external_id.in_(external_ids), ModelCatalog.is_deleted == 0,
        )
    ))
    created, skipped = [], []
    for item in body.models:
        if item.external_id in existing:
            skipped.append(item.external_id)
            continue
        m = _build_model_row(
            tenant_id=None if is_platform else provider.tenant_id, provider_id=provider.id, actor_id=actor_id,
            external_id=item.external_id, display_name=item.display_name or item.external_id[:128],
            model_kind=item.model_kind, capability_overrides=item.capability_overrides, context_window=item.context_window,
            standard_model=item.standard_model, max_output_tokens=item.max_output_tokens,
            embedding_dimensions=item.embedding_dimensions, dialect_config={}, status=item.status,
        )
        db.add(m)
        created.append(m)
    if created:
        with _scope_ctx(is_platform, "import_platform_models"):
            await flush_catalog(db)
            for m in created:
                audit(db, "model.imported", actor_id=actor_id, target_id=m.id, tenant_id=None if is_platform else provider.tenant_id)
            created_ids = [int(m.id) for m in created]
            await commit_catalog(db)
            by_id = {int(m.id): m for m in (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(created_ids)).order_by(ModelCatalog.id))).all()}
            created = [by_id[mid] for mid in created_ids if mid in by_id]
    return ModelImportOut(created=await _serialize_models_batch(db, created, actor=actor), skipped_existing=skipped)


async def list_models(
    db: AsyncSession, *, is_admin: bool | None = None, usable: bool = False, provider_id: int | None = None,
    model_kind: ModelKind | None = None, capability: ModelCapability | None = None, status: int | None = None,
    q: str | None = None, page: int = 1, page_size: int = 20, default_max_output_tokens: int | None = None,
    required_max_output_tokens: int | None = None, requires_tools: bool = False,
    actor: RequestActorContext | None = None, actor_id: int | None = None, principal_ctx: GrantPrincipalContext | None = None,
) -> ModelPageOut:
    """统一模型目录查询：RBAC 管理视图（含草稿与双层作用域）与消费态严格两层 ResourceGrant 过滤。"""
    can_manage = (
        actor.is_platform_admin or actor.has_permission(PermissionCode.PROVIDER_MANAGE) or actor.has_permission(PermissionCode.MODEL_GRANT)
    ) if actor is not None else bool(is_admin)
    effective_usable = usable or not can_manage
    resolved_tid, ctx = await resolve_grant_principal_context(db, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx)
    is_platform_admin = bool(
        (actor and actor.is_platform_admin)
        or (principal_ctx and principal_ctx.is_platform_admin)
        or (actor is None and principal_ctx is None and is_admin)
    )

    conds: list[Any] = [ModelCatalog.is_deleted == 0]
    if model_kind is not None:
        conds.append(ModelCatalog.model_kind == model_kind)
    elif effective_usable:
        conds.append(ModelCatalog.model_kind == ModelKind.CHAT)
    if effective_usable:
        conds.extend([ModelCatalog.status == 1, ModelCatalog.published_version.is_not(None)])
    elif status is not None:
        conds.append(ModelCatalog.status == status)
    if provider_id is not None:
        conds.append(ModelCatalog.provider_id == provider_id)
    if q and q.strip():
        pat = f"%{q.strip()}%"
        conds.append(or_(ModelCatalog.display_name.ilike(pat), ModelCatalog.external_id.ilike(pat)))

    if not effective_usable:
        if not is_platform_admin and resolved_tid is not None:
            conds.append(or_(
                ModelCatalog.tenant_id == int(resolved_tid),
                and_(
                    ModelCatalog.tenant_id.is_(None), ModelCatalog.published_version.is_not(None),
                    ModelCatalog.id.in_(platform_granted_model_ids_subquery(resolved_tid)),
                ),
            ))
        if capability is None:
            total = int(await db.scalar(select(func.count()).select_from(ModelCatalog).where(*conds)) or 0)
            rows = list((await db.scalars(
                select(ModelCatalog).where(*conds).order_by(ModelCatalog.id).offset((page - 1) * page_size).limit(page_size)
            )).all())
            return ModelPageOut(items=await _serialize_models_batch(db, rows, actor=actor), total=total, page=page, page_size=page_size)
        all_rows = (await db.execute(
            select(ModelCatalog, ProviderConnection)
            .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
            .where(*conds).order_by(ModelCatalog.id)
        )).all()
        matched = [
            m for m, prov in all_rows
            if capability.value in effective_capabilities(m, provider_kind=(prov.kind if prov is not None else ProviderKind.OPENAI_CHAT))
        ]
        return ModelPageOut(
            items=await _serialize_models_batch(db, matched[(page - 1) * page_size : page * page_size], actor=actor),
            total=len(matched), page=page, page_size=page_size,
        )

    rows = list((await db.execute(
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
        .where(*conds, ProviderConnection.is_deleted == 0, ProviderConnection.status == 1)
        .order_by(ModelCatalog.id)
    )).all())
    authorized_ids = await filter_authorized_model_ids(db, ctx, [m for m, _p in rows]) if ctx is not None and rows else None
    chat_default_id = await resolve_default_slot_model_id(db, ModelDefaultSlot.CHAT)
    cap_tokens = required_max_output_tokens if required_max_output_tokens is not None else default_max_output_tokens
    filtered, elig_map = [], {}
    for model, prov in rows:
        if authorized_ids is not None and int(model.id) not in authorized_ids:
            continue
        eff_caps = effective_capabilities(model, provider_kind=prov.kind or ProviderKind.OPENAI_CHAT)
        if capability is not None and capability.value not in eff_caps:
            continue
        if model.model_kind == ModelKind.CHAT and not (ModelCapability.TEXT.value in eff_caps or model.availability_failure is not None):
            continue
        issue = check_model_eligibility(model, prov, max_output_tokens=cap_tokens, requires_tools=requires_tools)
        filtered.append(model)
        elig_map[int(model.id)] = (True, None, None) if issue is None else (False, issue[0], issue[1])
    filtered.sort(key=lambda m: (0 if m.id == chat_default_id else 1, 0 if elig_map[int(m.id)][0] else 1, m.id))
    return ModelPageOut(
        items=await _serialize_models_batch(db, filtered[(page - 1) * page_size : page * page_size], eligibility_map=elig_map, actor=actor),
        total=len(filtered), page=page, page_size=page_size,
    )


async def get_model_detail(db: AsyncSession, model_id: int, *, actor: RequestActorContext | None = None) -> ModelOut:
    model = await get_model_or_404(db, model_id)
    await _require_model_visible(db, model, actor)
    return (await _serialize_models_batch(db, [model], actor=actor))[0]


async def get_model_references(db: AsyncSession, model_id: int, *, actor: RequestActorContext | None = None) -> ModelReferencesOut:
    model = await get_model_or_404(db, model_id)
    await _require_model_visible(db, model, actor)
    cross = model.tenant_id is None and (actor is None or actor.is_platform_admin)
    filter_tid = int(model.tenant_id) if model.tenant_id is not None else (int(actor.tenant_id) if actor is not None and not actor.is_platform_admin else None)
    refs, _, _ = await _scan_references_for_models(db, [model], cross_tenant=cross, filter_tenant_id=filter_tid)
    return refs[int(model.id)]


async def update_model(
    db: AsyncSession, model_id: int, actor_id: int, body: ModelUpdateIn, *, expected_version: int, actor: RequestActorContext | None = None,
) -> ModelOut:
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    _require_version(model, expected_version, "模型")
    fields, prev_identity = body.model_fields_set, (model.provider_id, model.external_id, model.model_kind)
    breaking = (
        ("status" in fields and body.status == 0)
        or bool(fields & {"model_kind", "context_window"})
        or ("capability_overrides" in fields and body.capability_overrides is not None and body.capability_overrides.get(ModelCapability.TEXT) is False)
    )
    if breaking:
        refs, agents, _ = await _scan_references_for_models(
            db, [model], cross_tenant=model.tenant_id is None, filter_tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
        )
        if agents:
            raise CustomException(
                status_code=409, error_code="MODEL_IN_USE",
                detail="模型仍被 Agent 引用（默认、摘要或备选模型），请使用停用迁移接口或先更换",
                data=refs[int(model.id)].model_dump(mode="json"),
            )
    if "provider_id" in fields:
        if body.provider_id is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="所属通道不能为空")
        new_prov = await get_provider_or_404(db, body.provider_id)
        if model.tenant_id is None and new_prov.tenant_id is not None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="平台级模型不能绑定到租户级推理通道")
        if model.tenant_id is not None and new_prov.tenant_id is None and actor is not None and not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="租户管理员不能将模型迁移到平台级通道")
        model.provider_id = body.provider_id
    for name in _MODEL_MUTABLE_FIELDS:
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in _MODEL_REQ_FIELDS and value is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="必填字段不能为空")
        setattr(model, name, value.strip() if name in {"external_id", "display_name"} else value)
    if "standard_model" in fields:
        model.standard_model = _validate_standard_model_or_422(body.standard_model)
    if "dialect_config" in fields:
        model.dialect_config = dict(body.dialect_config or {})
    if "capability_overrides" in fields:
        if body.capability_overrides is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="能力覆写不能为 null")
        model.capability_overrides = _merge_overrides(model.capability_overrides, body.capability_overrides)
    if (model.provider_id, model.external_id, model.model_kind) != prev_identity:
        model.probe_status, model.availability_failure, model.availability_checked_at = ModelProbeStatus.IDLE.value, None, None
    with _scope_ctx(model.tenant_id is None, "update_platform_model"):
        if model.status == 0:
            slot_del = delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.model_id == model.id)
            if model.tenant_id is not None:
                slot_del = slot_del.where(ModelDefaultSlotBinding.tenant_id == model.tenant_id)
            await db.execute(slot_del)
        model.version += 1
        audit(db, "model.updated", actor_id=actor_id, target_id=model.id, tenant_id=model.tenant_id)
        await commit_catalog(db)
        await db.refresh(model)
    return (await _serialize_models_batch(db, [model], actor=actor))[0]


async def _deactivate_or_delete_model(
    db: AsyncSession, model_id: int, actor_id: int, migration: ModelMigrationIn | None, *,
    expected_version: int, actor: RequestActorContext | None, delete_row: bool,
) -> ModelDeactivateOut:
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    _require_version(model, expected_version, "模型")
    refs, agents, usages = await _scan_references_for_models(
        db, [model], cross_tenant=model.tenant_id is None, filter_tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
    )
    if refs[int(model.id)].total_agents > 0 and migration is None:
        detail = "模型仍被 Agent 引用（默认、摘要或备选模型），请传入迁移策略或先更换" if delete_row else "模型仍被 Agent 引用且未提供迁移策略"
        raise CustomException(status_code=409, error_code="MODEL_IN_USE", detail=detail, data=refs[int(model.id)].model_dump(mode="json"))
    counts = await _migrate_models_in_tx(
        db, [model], excluded_model_ids={int(model.id)}, migrations_by_model_id={int(model.id): migration} if migration is not None else {},
        agents_by_id=agents, model_agent_usages=usages, actor=actor, actor_id=actor_id,
    )
    model.status, model.version = 0, model.version + 1
    if delete_row:
        model.is_deleted, model.published_version, model.published_snapshot = model.id, None, None
        model.external_id = f"deleted_{model.id}_{model.external_id}"[:255]
    with _scope_ctx(model.tenant_id is None, "delete_platform_model" if delete_row else "deactivate_platform_model"):
        if delete_row:
            await revoke_all_grants_for_resource(db, resource_type=ResourceType.MODEL, resource_id=int(model.id))
            audit(db, "model.deleted", actor_id=actor_id, target_id=model.id, tenant_id=model.tenant_id)
            await db.commit()
        else:
            audit(db, "model.deactivated", actor_id=actor_id, target_id=model.id, **({"tenant_id": None} if model.tenant_id is None else {}))
            await commit_catalog(db)
    return ModelDeactivateOut(
        model_id=model.id, status=0, migrated_agents=counts[0], cleared_slots=counts[1],
        updated_projects=counts[2], updated_spaces=counts[3], updated_automations=counts[4],
    )


async def deactivate_model(
    db: AsyncSession, model_id: int, actor_id: int, body: ModelMigrationIn | None = None, *,
    expected_version: int, actor: RequestActorContext | None = None,
) -> ModelDeactivateOut:
    return await _deactivate_or_delete_model(db, model_id, actor_id, body, expected_version=expected_version, actor=actor, delete_row=False)


async def delete_model(
    db: AsyncSession, model_id: int, actor_id: int, *, expected_version: int,
    migration: ModelMigrationIn | None = None, actor: RequestActorContext | None = None,
) -> ModelDeactivateOut:
    return await _deactivate_or_delete_model(db, model_id, actor_id, migration, expected_version=expected_version, actor=actor, delete_row=True)


def _resolve_slot_tenant_id(tenant_id: int | None) -> int:
    return int(tenant_id) if tenant_id is not None else current_tenant_id_or_zero()


async def get_model_defaults(db: AsyncSession, *, tenant_id: int | None = None) -> ModelDefaultsOut:
    mapping = await load_effective_default_slot_map(db, tenant_id=tenant_id)
    return ModelDefaultsOut(
        chat_default=mapping.get(ModelDefaultSlot.CHAT.value), summary_default=mapping.get(ModelDefaultSlot.SUMMARY.value),
        embedding_default=mapping.get(ModelDefaultSlot.EMBEDDING.value), rerank_default=mapping.get(ModelDefaultSlot.RERANK.value),
    )


async def update_model_defaults(
    db: AsyncSession, actor_id: int, body: ModelDefaultsUpdateIn, *,
    tenant_id: int | None = None, is_platform_admin: bool = False, actor: RequestActorContext | None = None,
) -> ModelDefaultsOut:
    eff_admin = is_platform_admin or bool(actor is not None and actor.is_platform_admin)
    if tenant_id is not None:
        target_tid = int(tenant_id)
        if target_tid == 0 and not eff_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可修改平台全局默认槽位")
    else:
        target_tid = _resolve_slot_tenant_id(actor.tenant_id if actor is not None else None)
    fields, now = body.model_fields_set, shanghai_now(naive=True)
    for slot in ModelDefaultSlot:
        if slot.value not in fields:
            continue
        if (target_mid := getattr(body, slot.value)) is None:
            await db.execute(delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.tenant_id == target_tid, ModelDefaultSlotBinding.slot == slot.value))
            audit(db, "model.default_cleared", actor_id=actor_id, subject=slot.value)
            continue
        model = await get_model_or_404(db, target_mid)
        if model.tenant_id is None and not eff_admin and target_tid > 0:
            if int(model.id) not in await load_platform_granted_model_ids(db, target_tid, [int(model.id)]):
                raise CustomException(status_code=403, error_code="FORBIDDEN", detail="当前租户尚未获得该平台模型的使用授权")
        provider = await db.get(ProviderConnection, model.provider_id)
        if model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或所属通道不可用的模型不能设为默认")
        if ModelKind(model.model_kind) != _SLOT_ALLOWED_KINDS[slot]:
            raise CustomException(
                status_code=409, error_code="MODEL_KIND_MISMATCH",
                detail=f"默认槽位 {slot.value} 仅允许绑定 {_SLOT_ALLOWED_KINDS[slot].value} 类型模型",
            )
        if notice := model_availability_notice(model):
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=notice)
        if (existing := await db.get(ModelDefaultSlotBinding, (target_tid, slot.value))) is None:
            db.add(ModelDefaultSlotBinding(tenant_id=target_tid, slot=slot.value, model_id=model.id, updated_by=actor_id, updated_at=now))
        else:
            existing.model_id, existing.updated_by, existing.updated_at = model.id, actor_id, now
        audit(db, "model.default_changed", actor_id=actor_id, target_id=model.id, subject=slot.value)
    await commit_catalog(db)
    return await get_model_defaults(db, tenant_id=target_tid)


async def run_model_probe(db: AsyncSession, model_id: int, actor_id: int, *, actor: RequestActorContext | None = None) -> ModelTestOut:
    """执行轻量模型连通性探测（HTTP 期间不持有 DB 事务），严禁覆写 capability_overrides。"""
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或所属通道不可用的模型不能探测")
    target, snapshot = build_model_target(model, provider), (model.id, model.version)
    ext_id, m_kind, p_id, p_fp, is_platform = model.external_id, model.model_kind, provider.id, (provider.base_url, provider.kind), model.tenant_id is None
    await db.rollback()
    result = await probe_model(target=target)
    with _scope_ctx(is_platform, "probe_platform_model"):
        persisted, persisted_prov = await db.get(ModelCatalog, model_id), await db.get(ProviderConnection, p_id)
        if (
            persisted is None or persisted_prov is None or persisted.provider_id != p_id
            or persisted.is_deleted != 0 or persisted_prov.is_deleted != 0
            or persisted.status != 1 or persisted_prov.status != 1
            or persisted.external_id != ext_id or persisted.model_kind != m_kind
            or (persisted_prov.base_url, persisted_prov.kind) != p_fp
        ):
            raise CustomException(status_code=409, error_code="MODEL_CONCURRENTLY_CHANGED", detail="探测期间模型配置已变更，请重试")
        await record_model_availability(
            db, persisted, failure=None if result.available else result.failure,
            available=result.available, upstream_status_code=result.upstream_status_code, snapshot=snapshot,
        )
        await db.refresh(persisted)
        persisted.probe_status = ModelProbeStatus.VERIFIED.value if result.available else ModelProbeStatus.FAILED.value
        if result.embedding_dimensions and persisted.embedding_dimensions is None:
            persisted.embedding_dimensions = result.embedding_dimensions
        if persisted.availability_checked_at is None:
            persisted.availability_checked_at = shanghai_now(naive=True)
        audit(db, "model.probed", actor_id=actor_id, target_id=persisted.id, tenant_id=persisted.tenant_id)
        await db.commit()
    return result


async def _validate_model_grant_target(db: AsyncSession, tenant_id: int | None, resource_id: str) -> bool:
    if not str(resource_id).isdecimal():
        return False
    model = await db.scalar(select(ModelCatalog).where(ModelCatalog.id == int(resource_id), ModelCatalog.is_deleted == 0, ModelCatalog.status == 1))
    if model is None:
        return False
    if model.tenant_id is not None:
        return tenant_id is not None and int(model.tenant_id) == int(tenant_id)
    return True if tenant_id is None else int(model.id) in await load_platform_granted_model_ids(db, int(tenant_id), [int(model.id)])


def _hash_snapshot(snapshot: Mapping[str, Any]) -> str:
    return hashlib.sha256(json.dumps(snapshot, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


class ModelPublicationAdapter:
    """逻辑模型发布生命周期适配器。"""

    @staticmethod
    async def _load_model(db: AsyncSession, resource_id: int) -> ModelCatalog | None:
        return await db.scalar(select(ModelCatalog).where(ModelCatalog.id == int(resource_id), ModelCatalog.is_deleted == 0))

    async def inspect_asset(self, db: AsyncSession, resource_id: int) -> AssetPublicationMeta | None:
        if (model := await self._load_model(db, resource_id)) is None:
            return None
        provider = await db.scalar(select(ProviderConnection).where(ProviderConnection.id == model.provider_id, ProviderConnection.is_deleted == 0))
        enabled = bool(model.status == 1 and provider is not None and provider.status == 1)
        reason = (
            "模型已停用，无法发布" if model.status != 1
            else "所属推理通道不存在或已停用，无法发布" if provider is None or provider.status != 1
            else (model_availability_notice(model) or "模型存在访问故障，无法发布") if model.availability_failure is not None
            else None
        )
        pub_ver = int(model.published_version) if model.published_version is not None else None
        return AssetPublicationMeta(
            resource_type=ResourceType.MODEL.value, resource_id=int(model.id),
            tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
            owner_id=int(model.creator_id), name=model.display_name, current_version=int(model.version),
            published_version=pub_ver, has_unpublished_changes=bool(pub_ver is not None and int(model.version) > pub_ver),
            enabled=enabled, has_scripts=False, is_publishable=reason is None, non_publishable_reason=reason,
        )

    async def capture_publish_snapshot(self, db: AsyncSession, resource_id: int) -> tuple[int, dict[str, Any], str]:
        model = await get_model_or_404(db, int(resource_id))
        provider = await db.scalar(select(ProviderConnection).where(ProviderConnection.id == model.provider_id, ProviderConnection.is_deleted == 0))
        prov_kind = provider.kind if provider is not None else ProviderKind.OPENAI_CHAT
        snapshot: dict[str, Any] = {
            "model_id": int(model.id), "provider_id": int(model.provider_id), "provider_kind": str(prov_kind),
            "external_id": model.external_id, "display_name": model.display_name, "model_kind": str(model.model_kind),
            "native_capabilities": native_capabilities(model, provider_kind=prov_kind),
            "capability_overrides": dict(model.capability_overrides or {}),
            "effective_capabilities": effective_capabilities(model, provider_kind=prov_kind),
            "context_window": model.context_window, "standard_model": model.standard_model,
            "max_output_tokens": model.max_output_tokens, "embedding_dimensions": model.embedding_dimensions,
            "dialect_config": dict(model.dialect_config or {}),
        }
        return int(model.version), snapshot, _hash_snapshot(snapshot)

    async def commit_publication(
        self, db: AsyncSession, resource_id: int, *, target_version: int, snapshot: dict[str, Any] | None, snapshot_sha256: str | None,
    ) -> int:
        model = await get_model_or_404(db, int(resource_id))
        if snapshot is None:
            ver, eff_snapshot, _ = await self.capture_publish_snapshot(db, int(resource_id))
            eff_ver = int(target_version or ver)
        else:
            if snapshot_sha256 is not None and _hash_snapshot(snapshot) != snapshot_sha256:
                raise CustomException(status_code=409, error_code="SNAPSHOT_MISMATCH", detail="发布快照摘要校验不一致，已中止提交")
            eff_snapshot, eff_ver = dict(snapshot), int(target_version)
        model.published_version, model.published_snapshot = eff_ver, eff_snapshot
        with _scope_ctx(model.tenant_id is None, "commit_platform_model_publication"):
            await db.flush()
        return eff_ver

    async def clear_publication(self, db: AsyncSession, resource_id: int) -> None:
        if (model := await self._load_model(db, resource_id)) is None:
            return
        model.published_version = model.published_snapshot = None
        with _scope_ctx(model.tenant_id is None, "clear_platform_model_publication"):
            await db.flush()

    async def inspect_publish_dependencies(
        self, db: AsyncSession, resource_id: int, *, target_tenant_id: int | None, grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        del target_tenant_id, grants
        if (model := await self._load_model(db, resource_id)) is None:
            return []
        warnings: list[dict[str, Any]] = []
        if model.probe_status != ModelProbeStatus.VERIFIED.value:
            warnings.append({
                "code": "MODEL_NOT_PROBED", "severity": "warning", "resource_type": ResourceType.MODEL.value,
                "resource_id": int(model.id), "message": "该模型尚未通过连通性探测，建议先执行探测确认连通后再对外发布",
            })
        if model.availability_failure is not None:
            warnings.append({
                "code": "MODEL_AVAILABILITY_FAILURE", "severity": "warning", "resource_type": ResourceType.MODEL.value,
                "resource_id": int(model.id), "message": model_availability_notice(model) or "模型存在访问故障",
            })
        return warnings


def register_provider_governance_plugins() -> None:
    register_grant_target_validator(ResourceType.MODEL.value, _validate_model_grant_target)
    register_asset_publication_adapter(ResourceType.MODEL.value, ModelPublicationAdapter())
