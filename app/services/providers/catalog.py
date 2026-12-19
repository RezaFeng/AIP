# -*- coding: utf-8 -*-
"""内网与云端供应商连接、逻辑模型目录、多槽位默认模型、引用盘点迁移与治理发布适配器领域服务（v2）。"""

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
import hashlib
import json
from typing import Any, Literal

from pydantic import SecretStr
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_provider_credentials, encrypt_provider_credentials
from app.core.custom_exception import CustomException
from app.core.registry import PluginSlot
from app.core.enums.governance import (
    ApprovalTicketState,
    AssetOwnerScope,
    AssetPublishStatus,
    GrantAccessLevel,
    GranteeType,
    PermissionCode,
    ResourceType,
)
from app.core.enums.model import (
    ModelCapability,
    ModelDefaultSlot,
    ModelKind,
    ModelProbeStatus,
    ProviderAuthType,
    ProviderKind,
)
from app.core.security import RequestActorContext
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope
from app.models.agent import AgentConfig
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.schemas.provider import (
    ConnectionTestOut,
    DiscoveredModelOut,
    ModelAgentReferenceOut,
    ModelCreateIn,
    ModelDeactivateOut,
    ModelDefaultsOut,
    ModelDefaultsUpdateIn,
    ModelDiscoveryOut,
    ModelImportIn,
    ModelImportOut,
    ModelMigrationIn,
    ModelOut,
    ModelPageOut,
    ModelReferencesOut,
    ModelTestOut,
    ModelUpdateIn,
    ProviderCreateIn,
    ProviderDeactivateIn,
    ProviderDeactivateOut,
    ProviderKindOut,
    ProviderOut,
    ProviderPageOut,
    ProviderReferencesOut,
    ProviderUpdateIn,
    StandardModelOut,
)
from app.services.auth.grants import (
    GrantPrincipalContext,
    compute_share_scopes,
    principal_context_from_actor,
    resolve_principal_context,
    revoke_all_grants_for_resource,
    upsert_resource_grant,
)
from app.services.auth.hooks import (
    AssetPublicationMeta,
    register_asset_publication_adapter,
    register_grant_target_validator,
)
from app.services.auth.identity import audit
from app.services.providers.availability import (
    check_model_eligibility,
    effective_capabilities,
    filter_authorized_model_ids,
    load_default_slots_by_model,
    load_platform_granted_model_ids,
    model_availability_notice,
    native_capabilities,
    platform_granted_model_ids_subquery,
    record_model_availability,
    resolve_default_slot_model_id,
)
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    infer_model_kind,
    list_standard_models,
    normalize_standard_model_id,
    resolve_dialect,
    resolve_effective_context_window,
    supports_reasoning_effort,
    validate_base_url,
    validate_headers,
)
from app.services.providers.gateway import build_model_target
from app.services.providers.probe import probe_model, probe_provider

PROVIDER_KINDS: tuple[ProviderKindOut, ...] = (
    ProviderKindOut(
        kind=ProviderKind.OPENAI_CHAT,
        display_name="OpenAI Chat Completions (/chat/completions)",
        description="标准 OpenAI Chat Completions 协议（兼容 OpenAI、DeepSeek、vLLM、SGLang、MindIE、TEI 等网关）",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK],
        suggested_base_url="http://127.0.0.1:8000/v1",
    ),
    ProviderKindOut(
        kind=ProviderKind.OPENAI_RESPONSES,
        display_name="OpenAI Responses API (/responses)",
        description="OpenAI 官方 Responses 协议，原生支持推理条目、结构化输出与工具调用流",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK],
        suggested_base_url="https://api.openai.com/v1",
    ),
)

_SLOT_ALLOWED_KINDS: dict[ModelDefaultSlot, ModelKind] = {
    ModelDefaultSlot.CHAT: ModelKind.CHAT,
    ModelDefaultSlot.SUMMARY: ModelKind.CHAT,
    ModelDefaultSlot.EMBEDDING: ModelKind.EMBEDDING,
    ModelDefaultSlot.RERANK: ModelKind.RERANK,
}

_USAGE_FIELD_ORDER: tuple[Literal["default", "summary", "fallback"], ...] = ("default", "summary", "fallback")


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


async def commit_catalog(db: AsyncSession) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="CONFLICT", detail="连接名称或模型 ID 已存在") from None


async def flush_catalog(db: AsyncSession) -> None:
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="CONFLICT", detail="连接名称或模型 ID 已存在") from None


def _require_can_mutate_asset(
    resource_tenant_id: int | None,
    actor: RequestActorContext | None,
    *,
    asset_label: str,
) -> None:
    if resource_tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(
            status_code=403,
            error_code="FORBIDDEN",
            detail=f"仅平台超级管理员可管理平台级{asset_label}",
        )


def _can_edit_provider(provider: ProviderConnection, actor: RequestActorContext | None) -> bool:
    if actor is None:
        return False
    if provider.tenant_id is None:
        return actor.is_platform_admin
    return actor.is_platform_admin or (
        actor.has_permission(PermissionCode.PROVIDER_MANAGE) and int(provider.tenant_id) == int(actor.tenant_id)
    )


def _serialize_provider(
    provider: ProviderConnection,
    *,
    actor: RequestActorContext | None = None,
) -> ProviderOut:
    out = ProviderOut.model_validate(provider)
    return out.model_copy(
        update={
            "owner_scope": AssetOwnerScope.PLATFORM if provider.tenant_id is None else AssetOwnerScope.TENANT,
            "can_edit": _can_edit_provider(provider, actor),
        }
    )


def _normalize_overrides(raw: Mapping[ModelCapability, bool] | Mapping[str, bool] | None) -> dict[str, bool]:
    if not raw:
        return {}
    return {ModelCapability(k).value: bool(v) for k, v in raw.items()}


def _merge_overrides(
    existing: Mapping[str, Any] | None,
    patch: Mapping[ModelCapability, bool | None] | Mapping[str, bool | None],
) -> dict[str, bool]:
    """合并更新能力覆写：传空字典清空全部覆写恢复原生；某键传 None 删除该项恢复原生。"""
    if len(patch) == 0:
        return {}
    merged: dict[str, bool] = {
        ModelCapability(k).value: bool(v)
        for k, v in (existing or {}).items()
        if v is not None
    }
    for k, v in patch.items():
        key = ModelCapability(k).value
        if v is None:
            merged.pop(key, None)
        else:
            merged[key] = bool(v)
    return merged


def _snapshot_provider(provider: ProviderConnection) -> ProviderConnection:
    """脱离会话缓存一份 ProviderConnection 快照，避免在 HTTP 网络探测期间占用数据库连接。"""
    return ProviderConnection(
        id=provider.id,
        tenant_id=provider.tenant_id,
        name=provider.name,
        name_key=provider.name_key,
        kind=provider.kind,
        base_url=provider.base_url,
        auth_type=provider.auth_type,
        auth_config=dict(provider.auth_config or {}),
        encrypted_credentials=provider.encrypted_credentials,
        has_api_key=provider.has_api_key,
        has_custom_headers=provider.has_custom_headers,
        connect_timeout_seconds=provider.connect_timeout_seconds,
        first_token_timeout_seconds=provider.first_token_timeout_seconds,
        stream_idle_timeout_seconds=provider.stream_idle_timeout_seconds,
        max_concurrency=provider.max_concurrency,
        remark=provider.remark,
        status=provider.status,
        creator_id=provider.creator_id,
        version=provider.version,
        is_deleted=provider.is_deleted,
    )


def _extract_agent_model_usage(agent: AgentConfig, target_ids: set[int]) -> dict[int, set[Literal["default", "summary", "fallback"]]]:
    """同时检查 AgentConfig 主列与 published_snapshot 中对指定模型集合的引用位置。"""
    usages: dict[int, set[Literal["default", "summary", "fallback"]]] = {}

    def _mark(raw_id: Any, field: Literal["default", "summary", "fallback"]) -> None:
        if type(raw_id) is int and raw_id in target_ids:
            usages.setdefault(raw_id, set()).add(field)

    _mark(agent.default_model_id, "default")
    _mark(agent.summary_model_id, "summary")
    if isinstance(agent.fallback_model_ids, list):
        for fid in agent.fallback_model_ids:
            _mark(fid, "fallback")

    snap = agent.published_snapshot
    if isinstance(snap, Mapping):
        _mark(snap.get("default_model_id"), "default")
        _mark(snap.get("summary_model_id"), "summary")
        snap_fallbacks = snap.get("fallback_model_ids")
        if isinstance(snap_fallbacks, list):
            for fid in snap_fallbacks:
                _mark(fid, "fallback")

    return usages


async def _load_tenant_names_by_ids(db: AsyncSession, tenant_ids: Sequence[int]) -> dict[int, str]:
    unique_ids = sorted({int(tid) for tid in tenant_ids if tid is not None})
    if not unique_ids:
        return {}
    tenant_table = Base.metadata.tables.get("yp_tenant")
    if tenant_table is None:
        return {}
    rows = (
        await db.execute(
            select(tenant_table.c.id, tenant_table.c.name).where(
                tenant_table.c.id.in_(unique_ids),
                tenant_table.c.is_deleted == 0,
            )
        )
    ).all()
    return {int(tid): str(name) for tid, name in rows}


async def _scan_references_for_models(
    db: AsyncSession,
    models: Sequence[ModelCatalog],
    *,
    cross_tenant: bool,
    filter_tenant_id: int | None = None,
) -> tuple[dict[int, ModelReferencesOut], dict[int, AgentConfig], dict[int, dict[int, set[Literal["default", "summary", "fallback"]]]]]:
    """批量扫描指定模型集合在 Agent（含 published_snapshot）、默认槽位、项目、协作空间与自动化中的全部引用。"""
    model_list = list(models)
    model_ids = [int(m.id) for m in model_list]
    target_set = set(model_ids)
    if not model_ids:
        return {}, {}, {}

    async def _do_scan() -> tuple[
        dict[int, ModelReferencesOut],
        dict[int, AgentConfig],
        dict[int, dict[int, set[Literal["default", "summary", "fallback"]]]],
    ]:
        # 1) AgentConfig（含主列 + published_snapshot）
        agent_stmt = select(AgentConfig).where(AgentConfig.is_deleted == 0)
        if filter_tenant_id is not None:
            agent_stmt = agent_stmt.where(AgentConfig.tenant_id == int(filter_tenant_id))
        agent_rows = list((await db.scalars(agent_stmt.order_by(AgentConfig.id.asc()))).all())

        agents_by_id: dict[int, AgentConfig] = {}
        model_agent_usages: dict[int, dict[int, set[Literal["default", "summary", "fallback"]]]] = {
            mid: {} for mid in model_ids
        }
        tenant_ids_to_load: set[int] = set()
        for agent in agent_rows:
            matched = _extract_agent_model_usage(agent, target_set)
            if not matched:
                continue
            agents_by_id[int(agent.id)] = agent
            if agent.tenant_id is not None:
                tenant_ids_to_load.add(int(agent.tenant_id))
            for mid, fields in matched.items():
                model_agent_usages[mid][int(agent.id)] = fields

        tenant_names = await _load_tenant_names_by_ids(db, list(tenant_ids_to_load))

        # 2) ModelDefaultSlotBinding
        slot_stmt = select(ModelDefaultSlotBinding.model_id, ModelDefaultSlotBinding.slot).where(
            ModelDefaultSlotBinding.model_id.in_(model_ids)
        )
        if filter_tenant_id is not None:
            slot_stmt = slot_stmt.where(ModelDefaultSlotBinding.tenant_id == int(filter_tenant_id))
        slot_rows = (await db.execute(slot_stmt)).all()
        slots_by_model: dict[int, set[str]] = {mid: set() for mid in model_ids}
        for mid, slot_val in slot_rows:
            slots_by_model.setdefault(int(mid), set()).add(str(slot_val))

        # 3) Project.default_model_id
        project_counts: dict[int, int] = {mid: 0 for mid in model_ids}
        project_table = Base.metadata.tables.get("yp_project")
        if project_table is not None:
            proj_conds = [
                project_table.c.is_deleted == 0,
                project_table.c.default_model_id.in_(model_ids),
            ]
            if filter_tenant_id is not None:
                proj_conds.append(project_table.c.tenant_id == int(filter_tenant_id))
            proj_rows = (
                await db.execute(
                    select(project_table.c.default_model_id, func.count())
                    .where(*proj_conds)
                    .group_by(project_table.c.default_model_id)
                )
            ).all()
            for mid, cnt in proj_rows:
                if mid is not None:
                    project_counts[int(mid)] = int(cnt or 0)

        # 4) CollabSpace.default_model_id / router_model_id（按空间 ID 去重）
        space_ids_by_model: dict[int, set[str]] = {mid: set() for mid in model_ids}
        space_table = Base.metadata.tables.get("yp_collab_space")
        if space_table is not None:
            space_conds = [
                space_table.c.is_deleted == 0,
                or_(
                    space_table.c.default_model_id.in_(model_ids),
                    space_table.c.router_model_id.in_(model_ids),
                ),
            ]
            if filter_tenant_id is not None:
                space_conds.append(space_table.c.tenant_id == int(filter_tenant_id))
            space_rows = (
                await db.execute(
                    select(
                        space_table.c.id,
                        space_table.c.default_model_id,
                        space_table.c.router_model_id,
                    ).where(*space_conds)
                )
            ).all()
            for sid, dmid, rmid in space_rows:
                if dmid in target_set:
                    space_ids_by_model[int(dmid)].add(str(sid))
                if rmid in target_set:
                    space_ids_by_model[int(rmid)].add(str(sid))

        # 5) Automation.model_id
        automation_counts: dict[int, int] = {mid: 0 for mid in model_ids}
        auto_table = Base.metadata.tables.get("yp_automation")
        if auto_table is not None:
            auto_conds = [
                auto_table.c.is_deleted == 0,
                auto_table.c.model_id.in_(model_ids),
            ]
            if filter_tenant_id is not None:
                auto_conds.append(auto_table.c.tenant_id == int(filter_tenant_id))
            auto_rows = (
                await db.execute(
                    select(auto_table.c.model_id, func.count())
                    .where(*auto_conds)
                    .group_by(auto_table.c.model_id)
                )
            ).all()
            for mid, cnt in auto_rows:
                if mid is not None:
                    automation_counts[int(mid)] = int(cnt or 0)

        refs_by_model: dict[int, ModelReferencesOut] = {}
        for mid in model_ids:
            agent_refs: list[ModelAgentReferenceOut] = []
            for aid, used_fields in sorted(model_agent_usages[mid].items()):
                ag = agents_by_id[aid]
                ordered_fields = [f for f in _USAGE_FIELD_ORDER if f in used_fields]
                agent_refs.append(
                    ModelAgentReferenceOut(
                        agent_id=aid,
                        name=ag.name,
                        owner_id=int(ag.owner_id),
                        tenant_id=int(ag.tenant_id) if ag.tenant_id is not None else None,
                        tenant_name=tenant_names.get(int(ag.tenant_id)) if ag.tenant_id is not None else None,
                        usage_fields=ordered_fields,
                    )
                )
            ordered_slots = [s for s in ModelDefaultSlot if s.value in slots_by_model.get(mid, set())]
            refs_by_model[mid] = ModelReferencesOut(
                model_id=mid,
                total_agents=len(agent_refs),
                agents=agent_refs,
                default_slots=ordered_slots,
                project_count=project_counts.get(mid, 0),
                space_count=len(space_ids_by_model.get(mid, set())),
                automation_count=automation_counts.get(mid, 0),
            )
        return refs_by_model, agents_by_id, model_agent_usages

    if cross_tenant:
        with system_cross_tenant_scope("model_reference_scan"):
            return await _do_scan()
    return await _do_scan()


async def _load_platform_granted_tenants_for_model(
    db: AsyncSession,
    model_id: int,
    tenant_ids: Sequence[int],
) -> set[int]:
    """查询指定租户集合中哪些租户已在平台层（tenant_id IS NULL）获得指定模型授权。"""
    unique_tids = sorted({int(t) for t in tenant_ids if t is not None})
    if not unique_tids:
        return set()
    grant_table = Base.metadata.tables.get("yp_resource_grant")
    if grant_table is None:
        return set()
    now = shanghai_now(naive=True)
    rows = (
        await db.execute(
            select(grant_table.c.grantee_type, grant_table.c.grantee_id).where(
                grant_table.c.tenant_id.is_(None),
                grant_table.c.resource_type == ResourceType.MODEL.value,
                grant_table.c.resource_id == int(model_id),
                grant_table.c.is_deleted == 0,
                or_(grant_table.c.expires_at.is_(None), grant_table.c.expires_at > now),
                or_(
                    and_(
                        grant_table.c.grantee_type == GranteeType.PLATFORM_ALL.value,
                        grant_table.c.grantee_id == "*",
                    ),
                    and_(
                        grant_table.c.grantee_type == GranteeType.TENANT.value,
                        grant_table.c.grantee_id.in_([str(t) for t in unique_tids]),
                    ),
                ),
            )
        )
    ).all()
    granted: set[int] = set()
    for gtype, gid in rows:
        if str(gtype) == GranteeType.PLATFORM_ALL.value and str(gid) == "*":
            return set(unique_tids)
        if str(gtype) == GranteeType.TENANT.value and str(gid).isdecimal():
            granted.add(int(gid))
    return granted


def _rewrite_fallback_ids(
    raw_list: Any,
    *,
    src_id: int,
    replacement_id: int | None,
    current_default_id: int | None,
) -> tuple[list[int], bool]:
    if not isinstance(raw_list, list):
        return [], False
    changed = False
    rebuilt: list[int] = []
    seen: set[int] = set()
    for item in raw_list:
        if type(item) is int and item == src_id:
            changed = True
            if replacement_id is not None and replacement_id != current_default_id and replacement_id not in seen:
                rebuilt.append(replacement_id)
                seen.add(replacement_id)
            continue
        if type(item) is int:
            if item not in seen:
                rebuilt.append(item)
                seen.add(item)
    return rebuilt, changed


async def _migrate_models_in_tx(
    db: AsyncSession,
    source_models: Sequence[ModelCatalog],
    *,
    excluded_model_ids: set[int],
    migrations_by_model_id: Mapping[int, ModelMigrationIn],
    agents_by_id: Mapping[int, AgentConfig],
    model_agent_usages: Mapping[int, Mapping[int, set[Literal["default", "summary", "fallback"]]]],
    actor: RequestActorContext | None,
    actor_id: int,
) -> tuple[int, int, int, int, int]:
    """在当前事务中原子校验并执行模型引用迁移（Agent 主列+published_snapshot、默认槽位、项目、空间、自动化）。"""
    src_list = list(source_models)
    if not src_list:
        return 0, 0, 0, 0, 0

    src_by_id = {int(m.id): m for m in src_list}
    needs_cross_tenant = any(m.tenant_id is None for m in src_list)

    async def _do_migrate() -> tuple[int, int, int, int, int]:
        project_table = Base.metadata.tables.get("yp_project")
        space_table = Base.metadata.tables.get("yp_collab_space")
        auto_table = Base.metadata.tables.get("yp_automation")

        # 1) 计算每条 (src_id, agent_id) 的替换目标与每个 src_id 的全局目标
        global_targets: dict[int, int | None] = {}
        agent_targets: dict[tuple[int, int], int | None] = {}
        # target_check[(src_id, target_id)] -> (affected_tenant_ids, inherit_flag)
        target_tenants: dict[tuple[int, int], set[int]] = {}
        target_inherit: dict[tuple[int, int], bool] = {}

        for src in src_list:
            sid = int(src.id)
            mig = migrations_by_model_id.get(sid) or ModelMigrationIn(mode="follow_conversation")
            global_tid: int | None = mig.target_model_id if mig.mode == "replace" else None
            global_targets[sid] = global_tid

            ref_agents = model_agent_usages.get(sid, {})
            if mig.mode == "replace" and global_tid is None:
                missing_override = [aid for aid in ref_agents if aid not in mig.agent_overrides]
                if missing_override or (not ref_agents and not mig.agent_overrides):
                    raise CustomException(
                        status_code=422,
                        error_code="VALIDATION_ERROR",
                        detail="replace 迁移模式必须指定 target_model_id 或为全部受影响智能体提供 agent_overrides",
                    )

            for aid in ref_agents:
                if aid in mig.agent_overrides:
                    rep_id = mig.agent_overrides[aid]
                else:
                    rep_id = global_tid
                agent_targets[(sid, aid)] = rep_id
                if rep_id is not None:
                    pair = (sid, int(rep_id))
                    target_tenants.setdefault(pair, set())
                    ag = agents_by_id[aid]
                    if ag.tenant_id is not None:
                        target_tenants[pair].add(int(ag.tenant_id))
                    target_inherit[pair] = target_inherit.get(pair, False) or bool(mig.inherit_tenant_grants)

            # 非 Agent 资源的受影响租户也要纳入目标模型校验与平台租户授权校验
            if global_tid is not None:
                pair = (sid, int(global_tid))
                target_tenants.setdefault(pair, set())
                target_inherit[pair] = target_inherit.get(pair, False) or bool(mig.inherit_tenant_grants)
                if project_table is not None:
                    p_conds = [project_table.c.is_deleted == 0, project_table.c.default_model_id == sid]
                    if src.tenant_id is not None:
                        p_conds.append(project_table.c.tenant_id == int(src.tenant_id))
                    p_tids = (await db.scalars(select(project_table.c.tenant_id).distinct().where(*p_conds))).all()
                    target_tenants[pair].update(int(t) for t in p_tids if t is not None)
                if space_table is not None:
                    s_conds = [
                        space_table.c.is_deleted == 0,
                        or_(space_table.c.default_model_id == sid, space_table.c.router_model_id == sid),
                    ]
                    if src.tenant_id is not None:
                        s_conds.append(space_table.c.tenant_id == int(src.tenant_id))
                    s_tids = (await db.scalars(select(space_table.c.tenant_id).distinct().where(*s_conds))).all()
                    target_tenants[pair].update(int(t) for t in s_tids if t is not None)
                if auto_table is not None:
                    a_conds = [auto_table.c.is_deleted == 0, auto_table.c.model_id == sid]
                    if src.tenant_id is not None:
                        a_conds.append(auto_table.c.tenant_id == int(src.tenant_id))
                    a_tids = (await db.scalars(select(auto_table.c.tenant_id).distinct().where(*a_conds))).all()
                    target_tenants[pair].update(int(t) for t in a_tids if t is not None)

        # 2) 严格校验所有目标模型（同模态、启用、非待停用模型、无访问故障、租户授权）
        loaded_targets: dict[int, tuple[ModelCatalog, ProviderConnection]] = {}
        for (sid, tid), affected_tids in target_tenants.items():
            if tid in excluded_model_ids:
                raise CustomException(
                    status_code=409,
                    error_code="INVALID_MIGRATION_TARGET",
                    detail="迁移目标模型不能是当前待停用或待删除的模型",
                )
            if tid not in loaded_targets:
                tgt_model = await db.get(ModelCatalog, tid)
                if tgt_model is None or tgt_model.is_deleted != 0:
                    raise CustomException(status_code=404, error_code="NOT_FOUND", detail=f"迁移目标模型 #{tid} 不存在")
                tgt_prov = await db.get(ProviderConnection, tgt_model.provider_id)
                if tgt_model.status != 1 or tgt_prov is None or tgt_prov.is_deleted != 0 or tgt_prov.status != 1:
                    raise CustomException(
                        status_code=409,
                        error_code="INVALID_MIGRATION_TARGET",
                        detail=f"迁移目标模型 #{tid} 或其所属通道未启用",
                    )
                notice = model_availability_notice(tgt_model)
                if notice:
                    raise CustomException(
                        status_code=409,
                        error_code="INVALID_MIGRATION_TARGET",
                        detail=f"迁移目标模型 #{tid} 存在访问故障：{notice}",
                    )
                loaded_targets[tid] = (tgt_model, tgt_prov)

            src_model = src_by_id[sid]
            tgt_model, _tgt_prov = loaded_targets[tid]
            if ModelKind(tgt_model.model_kind) != ModelKind(src_model.model_kind):
                raise CustomException(
                    status_code=409,
                    error_code="MODEL_KIND_MISMATCH",
                    detail=f"迁移目标模型 #{tid} 的模态类别必须与原模型一致",
                )

            if src_model.tenant_id is not None:
                if tgt_model.tenant_id is not None and int(tgt_model.tenant_id) != int(src_model.tenant_id):
                    raise CustomException(
                        status_code=409,
                        error_code="INVALID_MIGRATION_TARGET",
                        detail="迁移目标模型不属于当前租户",
                    )
                if tgt_model.tenant_id is None:
                    granted = await _load_platform_granted_tenants_for_model(db, tid, [int(src_model.tenant_id)])
                    if int(src_model.tenant_id) not in granted:
                        raise CustomException(
                            status_code=409,
                            error_code="TARGET_MODEL_MISSING_TENANT_GRANT",
                            detail="当前租户尚未获得目标平台模型的使用授权",
                            data={"target_model_id": tid, "missing_tenant_ids": [int(src_model.tenant_id)]},
                        )
            else:
                # 平台模型迁移
                if tgt_model.tenant_id is not None:
                    foreign = sorted(t for t in affected_tids if t != int(tgt_model.tenant_id))
                    if foreign:
                        raise CustomException(
                            status_code=409,
                            error_code="INVALID_MIGRATION_TARGET",
                            detail="跨租户引用的平台模型不能统一替换为单一租户私有模型",
                            data={"target_model_id": tid, "missing_tenant_ids": foreign},
                        )
                elif affected_tids:
                    granted = await _load_platform_granted_tenants_for_model(db, tid, sorted(affected_tids))
                    missing = sorted(affected_tids - granted)
                    if missing:
                        allow_inherit = target_inherit.get((sid, tid), False) and (
                            actor is None or actor.is_platform_admin
                        )
                        if not allow_inherit:
                            raise CustomException(
                                status_code=409,
                                error_code="TARGET_MODEL_MISSING_TENANT_GRANT",
                                detail="目标平台模型尚未授权给所有受影响租户；请先授权或开启 inherit_tenant_grants",
                                data={"target_model_id": tid, "missing_tenant_ids": missing},
                            )
                        for missing_tid in missing:
                            await upsert_resource_grant(
                                db,
                                tenant_id=None,
                                resource_type=ResourceType.MODEL,
                                resource_id=tid,
                                grantee_type=GranteeType.TENANT,
                                grantee_id=str(missing_tid),
                                access_level=GrantAccessLevel.USE,
                                granted_by_user_id=actor_id,
                                skip_validators=True,
                            )

        # 3) 原子更新 AgentConfig（主列 + published_snapshot）并递增 version
        mutated_agent_ids: set[int] = set()
        for (sid, aid), rep_id in agent_targets.items():
            agent = agents_by_id[aid]
            changed = False
            if agent.default_model_id == sid:
                agent.default_model_id = rep_id
                changed = True
            if agent.summary_model_id == sid:
                agent.summary_model_id = rep_id
                changed = True
            new_fb, fb_changed = _rewrite_fallback_ids(
                agent.fallback_model_ids,
                src_id=sid,
                replacement_id=rep_id,
                current_default_id=agent.default_model_id,
            )
            if fb_changed:
                agent.fallback_model_ids = new_fb
                changed = True

            if isinstance(agent.published_snapshot, Mapping):
                snap = dict(agent.published_snapshot)
                snap_changed = False
                if snap.get("default_model_id") == sid:
                    snap["default_model_id"] = rep_id
                    snap_changed = True
                if snap.get("summary_model_id") == sid:
                    snap["summary_model_id"] = rep_id
                    snap_changed = True
                if "fallback_model_ids" in snap:
                    new_snap_fb, snap_fb_changed = _rewrite_fallback_ids(
                        snap.get("fallback_model_ids"),
                        src_id=sid,
                        replacement_id=rep_id,
                        current_default_id=snap.get("default_model_id"),
                    )
                    if snap_fb_changed:
                        snap["fallback_model_ids"] = new_snap_fb
                        snap_changed = True
                if snap_changed:
                    agent.published_snapshot = snap
                    changed = True

            if changed:
                mutated_agent_ids.add(aid)

        for aid in mutated_agent_ids:
            agents_by_id[aid].version += 1

        # 4) 清理 ModelDefaultSlotBinding
        cleared_slots = 0
        for src in src_list:
            slot_conds = [ModelDefaultSlotBinding.model_id == int(src.id)]
            if src.tenant_id is not None:
                slot_conds.append(ModelDefaultSlotBinding.tenant_id == int(src.tenant_id))
            cnt = int(
                await db.scalar(select(func.count()).select_from(ModelDefaultSlotBinding).where(*slot_conds)) or 0
            )
            if cnt > 0:
                await db.execute(delete(ModelDefaultSlotBinding).where(*slot_conds))
                cleared_slots += cnt

        # 5) 原子更新 Project / CollabSpace / Automation
        now = shanghai_now(naive=True)
        updated_project_ids: set[str] = set()
        updated_space_ids: set[str] = set()
        updated_auto_ids: set[str] = set()

        for src in src_list:
            sid = int(src.id)
            rep_id = global_targets.get(sid)

            if project_table is not None:
                p_conds = [project_table.c.is_deleted == 0, project_table.c.default_model_id == sid]
                if src.tenant_id is not None:
                    p_conds.append(project_table.c.tenant_id == int(src.tenant_id))
                p_ids = [str(pid) for pid in (await db.scalars(select(project_table.c.id).where(*p_conds))).all()]
                if p_ids:
                    await db.execute(
                        update(project_table)
                        .where(project_table.c.id.in_(p_ids))
                        .values(
                            default_model_id=rep_id,
                            version=project_table.c.version + 1,
                            update_time=now,
                        )
                    )
                    updated_project_ids.update(p_ids)

            if space_table is not None:
                s_def_conds = [space_table.c.is_deleted == 0, space_table.c.default_model_id == sid]
                s_rtr_conds = [space_table.c.is_deleted == 0, space_table.c.router_model_id == sid]
                if src.tenant_id is not None:
                    s_def_conds.append(space_table.c.tenant_id == int(src.tenant_id))
                    s_rtr_conds.append(space_table.c.tenant_id == int(src.tenant_id))
                def_sids = [str(x) for x in (await db.scalars(select(space_table.c.id).where(*s_def_conds))).all()]
                if def_sids:
                    await db.execute(
                        update(space_table)
                        .where(space_table.c.id.in_(def_sids))
                        .values(
                            default_model_id=rep_id,
                            version=space_table.c.version + 1,
                            update_time=now,
                        )
                    )
                    updated_space_ids.update(def_sids)
                rtr_sids = [str(x) for x in (await db.scalars(select(space_table.c.id).where(*s_rtr_conds))).all()]
                if rtr_sids:
                    await db.execute(
                        update(space_table)
                        .where(space_table.c.id.in_(rtr_sids))
                        .values(
                            router_model_id=rep_id,
                            version=space_table.c.version + 1,
                            update_time=now,
                        )
                    )
                    updated_space_ids.update(rtr_sids)

            if auto_table is not None:
                a_conds = [auto_table.c.is_deleted == 0, auto_table.c.model_id == sid]
                if src.tenant_id is not None:
                    a_conds.append(auto_table.c.tenant_id == int(src.tenant_id))
                a_ids = [str(aid) for aid in (await db.scalars(select(auto_table.c.id).where(*a_conds))).all()]
                if a_ids:
                    await db.execute(
                        update(auto_table)
                        .where(auto_table.c.id.in_(a_ids))
                        .values(
                            model_id=rep_id,
                            version=auto_table.c.version + 1,
                            update_time=now,
                        )
                    )
                    updated_auto_ids.update(a_ids)

        await db.flush()
        return (
            len(mutated_agent_ids),
            cleared_slots,
            len(updated_project_ids),
            len(updated_space_ids),
            len(updated_auto_ids),
        )

    if needs_cross_tenant:
        with system_cross_tenant_scope("atomic_model_migration"):
            return await _do_migrate()
    return await _do_migrate()


def _apply_provider_credentials(provider: ProviderConnection, body: ProviderCreateIn | ProviderUpdateIn) -> bool:
    fields = body.model_fields_set
    secret_fields = {"api_key", "custom_headers", "access_key", "secret_key", "client_id", "client_secret"}
    if not (fields & secret_fields):
        return False
    current = decrypt_provider_credentials(provider.encrypted_credentials)
    updated = {
        "api_key": current["api_key"],
        "secret_headers": dict(current["secret_headers"]),
        "access_key": current["access_key"],
        "secret_key": current["secret_key"],
        "client_id": current["client_id"],
        "client_secret": current["client_secret"],
    }
    for key in ("api_key", "access_key", "secret_key", "client_id", "client_secret"):
        if key in fields:
            raw_val = getattr(body, key)
            updated[key] = raw_val.get_secret_value().strip() if isinstance(raw_val, SecretStr) else None
    if "custom_headers" in fields:
        raw_headers = body.custom_headers or {}
        headers = {str(name): value.get_secret_value() for name, value in raw_headers.items()}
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
    static_headers = cleaned.get("static_headers")
    if static_headers is not None:
        if not isinstance(static_headers, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in static_headers.items()
        ):
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="static_headers 须为字符串键值对象")
        validate_headers(static_headers)
    passthrough = cleaned.get("passthrough_headers")
    if passthrough is not None:
        allowed_sources = {
            "user_id",
            "username",
            "session_id",
            "thread_id",
            "run_id",
            "trace_id",
            "tenant_id",
            "tenant_slug",
            "employee_no",
            "org_code",
        }
        if not isinstance(passthrough, dict) or any(
            not isinstance(k, str) or v not in allowed_sources for k, v in passthrough.items()
        ):
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="passthrough_headers 仅支持映射到受控上下文字段")
        validate_headers({k: "sample" for k in passthrough})
    return cleaned


def _infer_auth_type(body: ProviderCreateIn) -> ProviderAuthType:
    if body.auth_type is not None:
        return body.auth_type
    if body.access_key or body.secret_key:
        return ProviderAuthType.HMAC_AK_SK
    if body.client_id or body.client_secret:
        return ProviderAuthType.OAUTH2_CLIENT_CREDENTIALS
    if body.api_key:
        return ProviderAuthType.BEARER
    if body.custom_headers:
        return ProviderAuthType.STATIC_HEADERS
    return ProviderAuthType.NONE


async def create_provider(
    db: AsyncSession,
    actor_id: int,
    body: ProviderCreateIn,
    *,
    actor: RequestActorContext | None = None,
) -> ProviderOut:
    is_platform_scope = body.scope == AssetOwnerScope.PLATFORM
    if is_platform_scope and (actor is None or not actor.is_platform_admin):
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可创建平台级推理通道")

    name = body.name.strip()
    auth_config = _validate_auth_config(body.auth_config)
    provider = ProviderConnection(
        tenant_id=None if is_platform_scope else (actor.tenant_id if actor is not None else None),
        name=name,
        name_key=name.lower(),
        kind=body.kind,
        base_url=validate_base_url(body.base_url),
        auth_type=_infer_auth_type(body),
        auth_config=auth_config,
        connect_timeout_seconds=body.connect_timeout_seconds,
        first_token_timeout_seconds=body.first_token_timeout_seconds,
        stream_idle_timeout_seconds=body.stream_idle_timeout_seconds,
        max_concurrency=body.max_concurrency,
        remark=body.remark,
        status=body.status,
        version=1,
        is_deleted=0,
        creator_id=actor_id,
    )
    _apply_provider_credentials(provider, body)
    db.add(provider)
    if is_platform_scope:
        with system_cross_tenant_scope("create_platform_provider"):
            await flush_catalog(db)
            audit(db, "provider.created", actor_id=actor_id, target_id=provider.id, tenant_id=None)
            await commit_catalog(db)
            await db.refresh(provider)
    else:
        await flush_catalog(db)
        audit(db, "provider.created", actor_id=actor_id, target_id=provider.id)
        await commit_catalog(db)
        await db.refresh(provider)
    return _serialize_provider(provider, actor=actor)


async def list_providers(
    db: AsyncSession,
    *,
    page: int = 1,
    page_size: int = 20,
    kind: ProviderKind | None = None,
    status: int | None = None,
    actor: RequestActorContext | None = None,
) -> ProviderPageOut:
    conditions = [ProviderConnection.is_deleted == 0]
    if kind is not None:
        conditions.append(ProviderConnection.kind == kind)
    if status is not None:
        conditions.append(ProviderConnection.status == status)
    total = await db.scalar(select(func.count()).select_from(ProviderConnection).where(*conditions))
    rows = (
        await db.scalars(
            select(ProviderConnection)
            .where(*conditions)
            .order_by(ProviderConnection.id)
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return ProviderPageOut(
        items=[_serialize_provider(row, actor=actor) for row in rows],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def get_provider_detail(
    db: AsyncSession,
    provider_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ProviderOut:
    provider = await get_provider_or_404(db, provider_id)
    return _serialize_provider(provider, actor=actor)


async def get_provider_references(
    db: AsyncSession,
    provider_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ProviderReferencesOut:
    provider = await get_provider_or_404(db, provider_id)
    models = list(
        (
            await db.scalars(
                select(ModelCatalog)
                .where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0)
                .order_by(ModelCatalog.id.asc())
            )
        ).all()
    )
    cross_tenant = provider.tenant_id is None and (actor is None or actor.is_platform_admin)
    filter_tid = (
        int(provider.tenant_id)
        if provider.tenant_id is not None
        else (int(actor.tenant_id) if actor is not None and not actor.is_platform_admin else None)
    )
    refs_by_model, agents_by_id, _usages = await _scan_references_for_models(
        db,
        models,
        cross_tenant=cross_tenant,
        filter_tenant_id=filter_tid,
    )
    return ProviderReferencesOut(
        provider_id=provider.id,
        model_ids=[int(m.id) for m in models],
        total_agents=len(agents_by_id),
        models=[refs_by_model[int(m.id)] for m in models if int(m.id) in refs_by_model],
    )


ProviderInvalidationBroadcaster = Callable[..., Awaitable[None]]
_PROVIDER_INVALIDATION_BROADCASTER: PluginSlot[ProviderInvalidationBroadcaster] = PluginSlot(
    "providers.catalog.invalidation_broadcaster"
)


def register_provider_invalidation_broadcaster(broadcaster: ProviderInvalidationBroadcaster | None) -> None:
    """注册跨进程供应商失效/撤销广播回调（由 composition 装配，保持 providers -> runtime 零反向依赖）。"""
    _PROVIDER_INVALIDATION_BROADCASTER.set(broadcaster)


async def _invalidate_and_broadcast_provider(
    provider_id: int,
    *,
    abort_active: bool,
    reason: str,
    revoked_version: int | None = None,
    redis_enabled: bool = False,
) -> None:
    await get_provider_client_pool().invalidate_async(
        provider_id,
        abort_active=abort_active,
        reason=reason,
        revoked_version=revoked_version,
    )
    broadcaster = _PROVIDER_INVALIDATION_BROADCASTER.get()
    if broadcaster is not None:
        with suppress(Exception):
            await broadcaster(
                provider_id=provider_id,
                abort_active=abort_active,
                reason=reason,
                revoked_version=revoked_version,
                redis_enabled=redis_enabled,
            )


async def update_provider(
    db: AsyncSession,
    provider_id: int,
    actor_id: int,
    body: ProviderUpdateIn,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
    redis_enabled: bool = False,
) -> ProviderOut:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    if provider.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="推理通道版本已变化，请刷新后重试")
    fields = body.model_fields_set
    previous_base_url = provider.base_url
    previous_kind = provider.kind

    required_fields = {
        "name",
        "kind",
        "auth_type",
        "connect_timeout_seconds",
        "first_token_timeout_seconds",
        "stream_idle_timeout_seconds",
        "status",
    }
    for name in (
        "name",
        "kind",
        "auth_type",
        "connect_timeout_seconds",
        "first_token_timeout_seconds",
        "stream_idle_timeout_seconds",
        "max_concurrency",
        "remark",
        "status",
    ):
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in required_fields and value is None:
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
    endpoint_identity_changed = previous_base_url != provider.base_url or previous_kind != provider.kind

    affected_models = list(
        (
            await db.scalars(
                select(ModelCatalog)
                .where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0)
                .order_by(ModelCatalog.id.asc())
            )
        ).all()
    )
    affected_model_ids = [int(m.id) for m in affected_models]

    if "status" in fields and body.status == 0 and affected_models:
        refs_by_model, agents_by_id, _usages = await _scan_references_for_models(
            db,
            affected_models,
            cross_tenant=provider.tenant_id is None,
            filter_tenant_id=int(provider.tenant_id) if provider.tenant_id is not None else None,
        )
        if agents_by_id:
            prov_refs = ProviderReferencesOut(
                provider_id=provider.id,
                model_ids=affected_model_ids,
                total_agents=len(agents_by_id),
                models=[refs_by_model[mid] for mid in affected_model_ids if mid in refs_by_model],
            )
            raise CustomException(
                status_code=409,
                error_code="PROVIDER_IN_USE",
                detail="通道下模型仍被 Agent 引用（默认、摘要或备选模型），请使用停用迁移接口或先更换后再停用",
                data=prov_refs.model_dump(mode="json"),
            )

    provider.version += 1

    async def _persist() -> None:
        await flush_catalog(db)
        if affected_model_ids:
            if endpoint_identity_changed:
                await db.execute(
                    update(ModelCatalog)
                    .where(ModelCatalog.id.in_(affected_model_ids))
                    .values(
                        probe_status=ModelProbeStatus.IDLE.value,
                        availability_failure=None,
                        availability_checked_at=None,
                    )
                )
            elif creds_changed:
                await db.execute(
                    update(ModelCatalog)
                    .where(
                        ModelCatalog.id.in_(affected_model_ids),
                        ModelCatalog.availability_failure.in_(("model_authentication", "model_access_denied")),
                    )
                    .values(availability_failure=None, availability_checked_at=None)
                )
        audit(
            db,
            "provider.updated",
            actor_id=actor_id,
            target_id=provider.id,
            tenant_id=provider.tenant_id,
        )
        await commit_catalog(db)
        await db.refresh(provider)

    if provider.tenant_id is None:
        with system_cross_tenant_scope("update_platform_provider"):
            await _persist()
    else:
        await _persist()

    abort_active = bool(creds_changed or provider.status == 0)
    reason = "credentials_revoked" if abort_active else "config_changed"
    revoked_version: int = int(provider.version) if provider.status == 0 else max(0, int(provider.version) - 1)
    await _invalidate_and_broadcast_provider(
        provider.id,
        abort_active=abort_active,
        reason=reason,
        revoked_version=revoked_version,
        redis_enabled=redis_enabled,
    )
    return _serialize_provider(provider, actor=actor)


async def deactivate_provider(
    db: AsyncSession,
    provider_id: int,
    actor_id: int,
    body: ProviderDeactivateIn | None = None,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
    redis_enabled: bool = False,
) -> ProviderDeactivateOut:
    """单事务原子迁移全部通道下模型引用并停用供应商连接。"""
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    if provider.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="推理通道版本已变化，请刷新后重试")

    models = list(
        (
            await db.scalars(
                select(ModelCatalog)
                .where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0)
                .order_by(ModelCatalog.id.asc())
            )
        ).all()
    )
    model_ids = [int(m.id) for m in models]
    refs_by_model, agents_by_id, model_agent_usages = await _scan_references_for_models(
        db,
        models,
        cross_tenant=provider.tenant_id is None,
        filter_tenant_id=int(provider.tenant_id) if provider.tenant_id is not None else None,
    )

    migrations_by_model_id: dict[int, ModelMigrationIn] = {}
    for model in models:
        mid = int(model.id)
        policy = None
        if body is not None:
            policy = body.per_model.get(mid) or body.migration
        if policy is None and refs_by_model[mid].total_agents > 0:
            prov_refs = ProviderReferencesOut(
                provider_id=provider.id,
                model_ids=model_ids,
                total_agents=len(agents_by_id),
                models=[refs_by_model[x] for x in model_ids if x in refs_by_model],
            )
            raise CustomException(
                status_code=409,
                error_code="PROVIDER_IN_USE",
                detail="通道下存在被 Agent 引用的模型且未提供迁移策略",
                data=prov_refs.model_dump(mode="json"),
            )
        if policy is not None:
            migrations_by_model_id[mid] = policy

    migrated_agents, cleared_slots, updated_projects, updated_spaces, updated_automations = await _migrate_models_in_tx(
        db,
        models,
        excluded_model_ids=set(model_ids),
        migrations_by_model_id=migrations_by_model_id,
        agents_by_id=agents_by_id,
        model_agent_usages=model_agent_usages,
        actor=actor,
        actor_id=actor_id,
    )

    provider.status = 0
    provider.version += 1
    if provider.tenant_id is None:
        with system_cross_tenant_scope("deactivate_platform_provider"):
            audit(db, "provider.deactivated", actor_id=actor_id, target_id=provider.id, tenant_id=None)
            await commit_catalog(db)
    else:
        audit(db, "provider.deactivated", actor_id=actor_id, target_id=provider.id)
        await commit_catalog(db)
    await _invalidate_and_broadcast_provider(
        provider.id,
        abort_active=True,
        reason="provider_deactivated",
        revoked_version=int(provider.version),
        redis_enabled=redis_enabled,
    )
    return ProviderDeactivateOut(
        provider_id=provider.id,
        status=0,
        migrated_agents=migrated_agents,
        cleared_slots=cleared_slots,
        updated_projects=updated_projects,
        updated_spaces=updated_spaces,
        updated_automations=updated_automations,
    )


async def delete_provider(
    db: AsyncSession,
    provider_id: int,
    actor_id: int,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
    redis_enabled: bool = False,
) -> None:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    if provider.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="推理通道版本已变化，请刷新后重试")
    linked_model = await db.scalar(
        select(ModelCatalog.id).where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0).limit(1)
    )
    if linked_model is not None:
        raise CustomException(status_code=409, error_code="PROVIDER_IN_USE", detail="该连接仍关联模型，不能删除")
    provider.is_deleted = provider.id
    provider.status = 0
    provider.version += 1
    provider.name_key = f"deleted_{provider.id}_{provider.name_key}"[:128]
    if provider.tenant_id is None:
        with system_cross_tenant_scope("delete_platform_provider"):
            audit(db, "provider.deleted", actor_id=actor_id, target_id=provider.id, tenant_id=None)
            await db.commit()
    else:
        audit(db, "provider.deleted", actor_id=actor_id, target_id=provider.id)
        await db.commit()
    await _invalidate_and_broadcast_provider(
        provider.id,
        abort_active=True,
        reason="provider_deleted",
        revoked_version=int(provider.version),
        redis_enabled=redis_enabled,
    )


async def test_provider_connection(
    db: AsyncSession,
    provider_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ConnectionTestOut:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    provider_snapshot = _snapshot_provider(provider)
    await db.rollback()
    result = await probe_provider(provider_snapshot)
    if result.model_context_windows:
        existing_rows = list(
            (
                await db.scalars(
                    select(ModelCatalog).where(
                        ModelCatalog.provider_id == provider_id,
                        ModelCatalog.external_id.in_(list(result.model_context_windows.keys())),
                        ModelCatalog.is_deleted == 0,
                    )
                )
            ).all()
        )
        for row in existing_rows:
            detected_cw = result.model_context_windows.get(row.external_id)
            if detected_cw is not None and detected_cw > 0 and row.probed_context_window != detected_cw:
                row.probed_context_window = detected_cw
    audit(db, "provider.tested", actor_id=actor_id, target_id=provider_id)
    await db.commit()
    return result


async def discover_provider_models(
    db: AsyncSession,
    provider_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ModelDiscoveryOut:
    provider = await get_provider_or_404(db, provider_id)
    _require_can_mutate_asset(provider.tenant_id, actor, asset_label="推理通道")
    provider_snapshot = _snapshot_provider(provider)
    await db.rollback()
    probe = await probe_provider(provider_snapshot)
    existing_ids: set[str] = set()
    if probe.models:
        existing_rows = list(
            (
                await db.scalars(
                    select(ModelCatalog).where(
                        ModelCatalog.provider_id == provider_id,
                        ModelCatalog.external_id.in_(probe.models),
                        ModelCatalog.is_deleted == 0,
                    )
                )
            ).all()
        )
        dirty_probed = False
        for row in existing_rows:
            existing_ids.add(row.external_id)
            detected_cw = probe.model_context_windows.get(row.external_id)
            if detected_cw is not None and detected_cw > 0 and row.probed_context_window != detected_cw:
                row.probed_context_window = detected_cw
                dirty_probed = True
        if dirty_probed:
            await db.commit()
    items: list[DiscoveredModelOut] = []
    for model_id in probe.models:
        items.append(
            DiscoveredModelOut(
                external_id=model_id,
                display_name=probe.model_names.get(model_id, model_id)[:128],
                inferred_kind=infer_model_kind(model_id),
                detected_context_window=probe.model_context_windows.get(model_id),
                already_added=model_id in existing_ids,
            )
        )
    return ModelDiscoveryOut(
        available=probe.available,
        latency_ms=probe.latency_ms,
        upstream_status_code=probe.upstream_status_code,
        model_count=probe.model_count,
        failure=probe.failure,
        models=items,
    )


def search_standard_models(
    *,
    q: str | None = None,
    provider_id: str | None = None,
    limit: int = 50,
) -> list[StandardModelOut]:
    return [
        StandardModelOut(
            canonical_id=spec.canonical_id,
            provider_id=spec.provider_id,
            model_id=spec.model_id,
            display_name=spec.display_name,
            context_window=spec.context_window,
        )
        for spec in list_standard_models(q=q, provider_id=provider_id, limit=limit)
    ]


def _validate_standard_model_or_422(raw: str | None) -> str | None:
    try:
        return normalize_standard_model_id(raw)
    except ValueError as exc:
        raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail=str(exc)) from None


async def _load_pending_model_ticket_ids(
    db: AsyncSession,
    model_ids: Sequence[int],
    *,
    tenant_id: int | None = None,
) -> dict[int, str]:
    unique_ids = [int(mid) for mid in dict.fromkeys(model_ids) if mid]
    if not unique_ids:
        return {}
    ticket_table = Base.metadata.tables.get("yp_approval_ticket")
    if ticket_table is None:
        return {}
    conds = [
        ticket_table.c.resource_type == ResourceType.MODEL.value,
        ticket_table.c.resource_id.in_(unique_ids),
        ticket_table.c.state == ApprovalTicketState.PENDING.value,
        ticket_table.c.is_deleted == 0,
    ]
    if tenant_id is not None:
        conds.append(ticket_table.c.tenant_id == int(tenant_id))
    rows = (
        await db.execute(
            select(ticket_table.c.resource_id, ticket_table.c.id)
            .where(*conds)
            .order_by(ticket_table.c.create_time.desc(), ticket_table.c.id.desc())
        )
    ).all()
    pending: dict[int, str] = {}
    for rid, tid in rows:
        pending.setdefault(int(rid), str(tid))
    return pending


async def _serialize_models_batch(
    db: AsyncSession,
    models: Sequence[ModelCatalog],
    *,
    eligibility_map: dict[int, tuple[bool, Any, str | None]] | None = None,
    actor: RequestActorContext | None = None,
) -> list[ModelOut]:
    model_list = list(models)
    if not model_list:
        return []
    ids = [int(m.id) for m in model_list]
    provider_ids = sorted({int(m.provider_id) for m in model_list if m.provider_id})
    providers_by_id: dict[int, ProviderConnection] = {}
    if provider_ids:
        prov_rows = (
            await db.scalars(
                select(ProviderConnection).where(
                    ProviderConnection.id.in_(provider_ids),
                    ProviderConnection.is_deleted == 0,
                )
            )
        ).all()
        providers_by_id = {int(p.id): p for p in prov_rows}
    slots_map = await load_default_slots_by_model(db, ids)
    share_map = await compute_share_scopes(db, resource_type=ResourceType.MODEL, resource_ids=ids)
    scope = get_tenant_scope()
    resolved_tid = (
        actor.tenant_id
        if actor is not None
        else (scope.tenant_id if scope.mode == TenantScopeMode.TENANT else None)
    )
    pending_tickets = await _load_pending_model_ticket_ids(db, ids, tenant_id=resolved_tid)

    results: list[ModelOut] = []
    for model in model_list:
        prov = providers_by_id.get(int(model.provider_id))
        prov_kind = prov.kind if prov is not None else ProviderKind.OPENAI_CHAT
        elig = eligibility_map.get(int(model.id)) if eligibility_map is not None else None
        native_caps = [ModelCapability(c) for c in native_capabilities(model, provider_kind=prov_kind)]
        eff = [ModelCapability(c) for c in effective_capabilities(model, provider_kind=prov_kind)]
        overrides = {ModelCapability(k): bool(v) for k, v in (model.capability_overrides or {}).items()}
        owner_scope = AssetOwnerScope.PLATFORM if model.tenant_id is None else AssetOwnerScope.TENANT
        published_ver = int(model.published_version) if model.published_version is not None else None
        has_unpublished = bool(published_ver is not None and int(model.version) > published_ver)
        pending_ticket_id = pending_tickets.get(int(model.id))
        if pending_ticket_id is not None:
            publish_status = AssetPublishStatus.PENDING_APPROVAL
        elif published_ver is None:
            publish_status = AssetPublishStatus.DRAFT
        elif has_unpublished:
            publish_status = AssetPublishStatus.PUBLISHED_WITH_DRAFT
        else:
            publish_status = AssetPublishStatus.PUBLISHED
        _vis, share_scope = share_map.get(int(model.id), ("private", "private"))

        if actor is None:
            can_edit = False
            can_publish = False
            can_grant = False
        elif model.tenant_id is None:
            can_edit = actor.is_platform_admin
            can_grant = actor.is_platform_admin or actor.has_permission(PermissionCode.MODEL_GRANT)
            can_publish = actor.is_platform_admin or actor.has_permission(PermissionCode.MODEL_GRANT)
        else:
            same_tenant = int(model.tenant_id) == int(actor.tenant_id)
            can_edit = actor.is_platform_admin or (same_tenant and actor.has_permission(PermissionCode.PROVIDER_MANAGE))
            can_grant = actor.is_platform_admin or (same_tenant and actor.has_permission(PermissionCode.MODEL_GRANT))
            can_publish = can_edit or can_grant

        out = ModelOut(
            id=model.id,
            provider_id=model.provider_id,
            provider_name=prov.name if prov is not None else None,
            external_id=model.external_id,
            display_name=model.display_name,
            model_kind=ModelKind(model.model_kind),
            native_capabilities=native_caps,
            capability_overrides=overrides,
            effective_capabilities=eff,
            capabilities_verified=model.probe_status == ModelProbeStatus.VERIFIED.value,
            probe_status=ModelProbeStatus(model.probe_status or ModelProbeStatus.IDLE.value),
            availability_failure=model.availability_failure,
            availability_checked_at=model.availability_checked_at,
            context_window=model.context_window,
            probed_context_window=getattr(model, "probed_context_window", None),
            standard_model=model.standard_model,
            effective_context_window=resolve_effective_context_window(
                explicit_context_window=model.context_window,
                probed_context_window=getattr(model, "probed_context_window", None),
                standard_model=model.standard_model,
                external_id=model.external_id,
            ),
            max_output_tokens=model.max_output_tokens,
            embedding_dimensions=model.embedding_dimensions,
            dialect_config=dict(model.dialect_config or {}),
            supports_reasoning_effort=supports_reasoning_effort(
                resolve_dialect(model.dialect_config),
                provider_kind=prov_kind,
                external_id=model.external_id,
                has_reasoning=(ModelCapability.REASONING in eff),
            ),
            default_slots=slots_map.get(int(model.id), []),
            selectable=elig[0] if elig is not None else None,
            reason=elig[1] if elig is not None else None,
            notice=elig[2] if elig is not None else model_availability_notice(model),
            status=model.status,
            creator_id=model.creator_id,
            owner_scope=owner_scope,
            publish_status=publish_status,
            published_version=published_ver,
            has_unpublished_changes=has_unpublished,
            pending_ticket_id=pending_ticket_id,
            share_scope=share_scope,
            can_edit=can_edit,
            can_publish=can_publish,
            can_grant=can_grant,
            version=model.version,
            created_at=model.create_time,
            updated_at=model.update_time,
        )
        results.append(out)
    return results


async def create_model(
    db: AsyncSession,
    actor_id: int,
    body: ModelCreateIn,
    *,
    actor: RequestActorContext | None = None,
) -> ModelOut:
    provider = await get_provider_or_404(db, body.provider_id)
    is_platform_scope = body.scope == AssetOwnerScope.PLATFORM
    if is_platform_scope:
        if actor is None or not actor.is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可创建平台级模型")
        if provider.tenant_id is not None:
            raise CustomException(
                status_code=422,
                error_code="VALIDATION_ERROR",
                detail="平台级模型必须归属于平台级推理通道",
            )
    elif provider.tenant_id is None and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="租户管理员不能在平台级通道下创建模型")

    standard_model = _validate_standard_model_or_422(body.standard_model)
    model = ModelCatalog(
        tenant_id=None if is_platform_scope else (actor.tenant_id if actor is not None else provider.tenant_id),
        provider_id=provider.id,
        external_id=body.external_id.strip(),
        display_name=body.display_name.strip(),
        model_kind=body.model_kind,
        capability_overrides=_normalize_overrides(body.capability_overrides),
        probe_status=ModelProbeStatus.IDLE.value,
        context_window=body.context_window,
        standard_model=standard_model,
        max_output_tokens=body.max_output_tokens,
        embedding_dimensions=body.embedding_dimensions,
        dialect_config=dict(body.dialect_config or {}),
        status=body.status,
        version=1,
        is_deleted=0,
        creator_id=actor_id,
    )
    db.add(model)
    if is_platform_scope:
        with system_cross_tenant_scope("create_platform_model"):
            await flush_catalog(db)
            audit(db, "model.created", actor_id=actor_id, target_id=model.id, tenant_id=None)
            await commit_catalog(db)
            await db.refresh(model)
    else:
        await flush_catalog(db)
        audit(db, "model.created", actor_id=actor_id, target_id=model.id)
        await commit_catalog(db)
        await db.refresh(model)
    return (await _serialize_models_batch(db, [model], actor=actor))[0]


async def import_models(
    db: AsyncSession,
    actor_id: int,
    body: ModelImportIn,
    *,
    actor: RequestActorContext | None = None,
) -> ModelImportOut:
    provider = await get_provider_or_404(db, body.provider_id)
    is_platform_scope = provider.tenant_id is None
    if is_platform_scope and actor is not None and not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可向平台级通道批量导入模型")

    external_ids = [item.external_id for item in body.models]
    if len(external_ids) != len(set(external_ids)):
        raise CustomException(status_code=422, error_code="DUPLICATE_EXTERNAL_ID", detail="请求中包含重复模型 ID")
    existing_ids = set(
        await db.scalars(
            select(ModelCatalog.external_id).where(
                ModelCatalog.provider_id == body.provider_id,
                ModelCatalog.external_id.in_(external_ids),
                ModelCatalog.is_deleted == 0,
            )
        )
    )
    created_models: list[ModelCatalog] = []
    skipped_existing: list[str] = []
    for item in body.models:
        if item.external_id in existing_ids:
            skipped_existing.append(item.external_id)
            continue
        model = ModelCatalog(
            tenant_id=None if is_platform_scope else provider.tenant_id,
            provider_id=provider.id,
            external_id=item.external_id,
            display_name=item.display_name or item.external_id[:128],
            model_kind=item.model_kind,
            capability_overrides=_normalize_overrides(item.capability_overrides),
            probe_status=ModelProbeStatus.IDLE.value,
            context_window=item.context_window,
            standard_model=_validate_standard_model_or_422(item.standard_model),
            max_output_tokens=item.max_output_tokens,
            embedding_dimensions=item.embedding_dimensions,
            dialect_config={},
            status=item.status,
            version=1,
            is_deleted=0,
            creator_id=actor_id,
        )
        db.add(model)
        created_models.append(model)

    if created_models:
        async def _persist() -> list[ModelCatalog]:
            await flush_catalog(db)
            for m in created_models:
                audit(
                    db,
                    "model.imported",
                    actor_id=actor_id,
                    target_id=m.id,
                    tenant_id=None if is_platform_scope else provider.tenant_id,
                )
            created_ids = [int(m.id) for m in created_models]
            await commit_catalog(db)
            refreshed = list(
                (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(created_ids)).order_by(ModelCatalog.id))).all()
            )
            by_id = {int(m.id): m for m in refreshed}
            return [by_id[mid] for mid in created_ids if mid in by_id]

        if is_platform_scope:
            with system_cross_tenant_scope("import_platform_models"):
                created_models = await _persist()
        else:
            created_models = await _persist()

    serialized = await _serialize_models_batch(db, created_models, actor=actor)
    return ModelImportOut(created=serialized, skipped_existing=skipped_existing)


async def list_models(
    db: AsyncSession,
    *,
    is_admin: bool | None = None,
    usable: bool = False,
    provider_id: int | None = None,
    model_kind: ModelKind | None = None,
    capability: ModelCapability | None = None,
    status: int | None = None,
    q: str | None = None,
    page: int = 1,
    page_size: int = 20,
    default_max_output_tokens: int | None = None,
    required_max_output_tokens: int | None = None,
    requires_tools: bool = False,
    actor: RequestActorContext | None = None,
    actor_id: int | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
) -> ModelPageOut:
    """统一模型目录查询：支持 RBAC 管理视图（含草稿与双层作用域）与消费态严格两层 ResourceGrant + 已发布过滤。"""
    if actor is not None:
        can_manage_catalog = (
            actor.is_platform_admin
            or actor.has_permission(PermissionCode.PROVIDER_MANAGE)
            or actor.has_permission(PermissionCode.MODEL_GRANT)
        )
    else:
        can_manage_catalog = bool(is_admin)
    effective_usable = usable or not can_manage_catalog

    conditions = [ModelCatalog.is_deleted == 0]
    scope = get_tenant_scope()
    resolved_tid = (
        principal_ctx.tenant_id
        if principal_ctx is not None
        else actor.tenant_id
        if actor is not None
        else (scope.tenant_id if scope.mode == TenantScopeMode.TENANT else None)
    )
    ctx: GrantPrincipalContext | None = None
    if principal_ctx is not None:
        ctx = principal_ctx
    elif actor is not None:
        ctx = principal_context_from_actor(actor)
    elif resolved_tid is not None and actor_id is not None:
        ctx = await resolve_principal_context(db, tenant_id=resolved_tid, user_id=actor_id)
    elif resolved_tid is not None:
        ctx = GrantPrincipalContext(tenant_id=resolved_tid, user_id=0)

    is_platform_admin = bool(
        (actor is not None and actor.is_platform_admin)
        or (principal_ctx is not None and principal_ctx.is_platform_admin)
        or (actor is None and principal_ctx is None and is_admin)
    )

    if model_kind is not None:
        conditions.append(ModelCatalog.model_kind == model_kind)
    elif effective_usable:
        conditions.append(ModelCatalog.model_kind == ModelKind.CHAT)
    if effective_usable:
        conditions.append(ModelCatalog.status == 1)
        conditions.append(ModelCatalog.published_version.is_not(None))
    elif status is not None:
        conditions.append(ModelCatalog.status == status)
    if provider_id is not None:
        conditions.append(ModelCatalog.provider_id == provider_id)
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        conditions.append(or_(ModelCatalog.display_name.ilike(pattern), ModelCatalog.external_id.ilike(pattern)))

    if not effective_usable:
        # 管理视图：平台管理员看平台+当前租户全部含草稿；租户管理员看本租户全部含草稿 + 已获平台授权的平台模型只读
        if not is_platform_admin and resolved_tid is not None:
            platform_subq = platform_granted_model_ids_subquery(resolved_tid)
            conditions.append(
                or_(
                    ModelCatalog.tenant_id == int(resolved_tid),
                    and_(
                        ModelCatalog.tenant_id.is_(None),
                        ModelCatalog.published_version.is_not(None),
                        ModelCatalog.id.in_(platform_subq),
                    ),
                )
            )
        if capability is None:
            total = await db.scalar(select(func.count()).select_from(ModelCatalog).where(*conditions))
            rows = list(
                (
                    await db.scalars(
                        select(ModelCatalog)
                        .where(*conditions)
                        .order_by(ModelCatalog.id)
                        .offset((page - 1) * page_size)
                        .limit(page_size)
                    )
                ).all()
            )
            return ModelPageOut(
                items=await _serialize_models_batch(db, rows, actor=actor),
                total=int(total or 0),
                page=page,
                page_size=page_size,
            )
        all_rows = list(
            (
                await db.execute(
                    select(ModelCatalog, ProviderConnection)
                    .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                    .where(*conditions)
                    .order_by(ModelCatalog.id)
                )
            ).all()
        )
        cap_filtered = [
            m
            for m, prov in all_rows
            if capability.value in effective_capabilities(m, provider_kind=(prov.kind if prov is not None else ProviderKind.OPENAI_CHAT))
        ]
        sliced = cap_filtered[(page - 1) * page_size : page * page_size]
        return ModelPageOut(
            items=await _serialize_models_batch(db, sliced, actor=actor),
            total=len(cap_filtered),
            page=page,
            page_size=page_size,
        )

    # 消费态视图：仅放行已发布且当前主体具备有效两层 ResourceGrant 的模型
    rows = list(
        (
            await db.execute(
                select(ModelCatalog, ProviderConnection)
                .join(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                .where(*conditions, ProviderConnection.is_deleted == 0, ProviderConnection.status == 1)
                .order_by(ModelCatalog.id)
            )
        ).all()
    )
    authorized_ids: set[int] | None = None
    if ctx is not None and rows:
        authorized_ids = await filter_authorized_model_ids(db, ctx, [m for m, _p in rows])

    chat_default_id = await resolve_default_slot_model_id(db, ModelDefaultSlot.CHAT)
    cap_tokens = required_max_output_tokens if required_max_output_tokens is not None else default_max_output_tokens
    filtered: list[ModelCatalog] = []
    elig_map: dict[int, tuple[bool, Any, str | None]] = {}
    for model, prov in rows:
        if authorized_ids is not None and int(model.id) not in authorized_ids:
            continue
        eff_caps = effective_capabilities(model, provider_kind=prov.kind or ProviderKind.OPENAI_CHAT)
        if capability is not None and capability.value not in eff_caps:
            continue
        if model.model_kind == ModelKind.CHAT and not (
            ModelCapability.TEXT.value in eff_caps or model.availability_failure is not None
        ):
            continue
        issue = check_model_eligibility(
            model,
            prov,
            max_output_tokens=cap_tokens,
            requires_tools=requires_tools,
        )
        filtered.append(model)
        if issue is None:
            elig_map[int(model.id)] = (True, None, None)
        else:
            elig_map[int(model.id)] = (False, issue[0], issue[1])
    filtered.sort(key=lambda m: (0 if m.id == chat_default_id else 1, 0 if elig_map[int(m.id)][0] else 1, m.id))
    total_usable = len(filtered)
    sliced = filtered[(page - 1) * page_size : page * page_size]
    return ModelPageOut(
        items=await _serialize_models_batch(db, sliced, eligibility_map=elig_map, actor=actor),
        total=total_usable,
        page=page,
        page_size=page_size,
    )


async def get_model_detail(
    db: AsyncSession,
    model_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ModelOut:
    model = await get_model_or_404(db, model_id)
    if model.tenant_id is None and actor is not None and not actor.is_platform_admin:
        granted = await load_platform_granted_model_ids(db, actor.tenant_id, [int(model.id)])
        if model.published_version is None or int(model.id) not in granted:
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="模型不存在")
    return (await _serialize_models_batch(db, [model], actor=actor))[0]


async def get_model_references(
    db: AsyncSession,
    model_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ModelReferencesOut:
    model = await get_model_or_404(db, model_id)
    if model.tenant_id is None and actor is not None and not actor.is_platform_admin:
        granted = await load_platform_granted_model_ids(db, actor.tenant_id, [int(model.id)])
        if model.published_version is None or int(model.id) not in granted:
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="模型不存在")
    cross_tenant = model.tenant_id is None and (actor is None or actor.is_platform_admin)
    filter_tid = (
        int(model.tenant_id)
        if model.tenant_id is not None
        else (int(actor.tenant_id) if actor is not None and not actor.is_platform_admin else None)
    )
    refs_by_model, _agents, _usages = await _scan_references_for_models(
        db,
        [model],
        cross_tenant=cross_tenant,
        filter_tenant_id=filter_tid,
    )
    return refs_by_model[int(model.id)]


async def update_model(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    body: ModelUpdateIn,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
) -> ModelOut:
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    if model.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="模型版本已变化，请刷新后重试")
    fields = body.model_fields_set
    previous_identity = (model.provider_id, model.external_id, model.model_kind)

    disabling_or_breaking = ("status" in fields and body.status == 0) or bool(fields & {"model_kind", "context_window"})
    if "capability_overrides" in fields and body.capability_overrides is not None:
        if body.capability_overrides.get(ModelCapability.TEXT) is False:
            disabling_or_breaking = True
    if disabling_or_breaking:
        refs_by_model, agents_by_id, _usages = await _scan_references_for_models(
            db,
            [model],
            cross_tenant=model.tenant_id is None,
            filter_tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
        )
        if agents_by_id:
            raise CustomException(
                status_code=409,
                error_code="MODEL_IN_USE",
                detail="模型仍被 Agent 引用（默认、摘要或备选模型），请使用停用迁移接口或先更换",
                data=refs_by_model[int(model.id)].model_dump(mode="json"),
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

    for name in ("external_id", "display_name", "model_kind", "context_window", "max_output_tokens", "embedding_dimensions", "status"):
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in {"external_id", "display_name", "model_kind", "status"} and value is None:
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

    if (model.provider_id, model.external_id, model.model_kind) != previous_identity:
        model.probe_status = ModelProbeStatus.IDLE.value
        model.availability_failure = None
        model.availability_checked_at = None

    async def _persist() -> None:
        if model.status == 0:
            slot_del = delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.model_id == model.id)
            if model.tenant_id is not None:
                slot_del = slot_del.where(ModelDefaultSlotBinding.tenant_id == model.tenant_id)
            await db.execute(slot_del)
        model.version += 1
        audit(db, "model.updated", actor_id=actor_id, target_id=model.id, tenant_id=model.tenant_id)
        await commit_catalog(db)
        await db.refresh(model)

    if model.tenant_id is None:
        with system_cross_tenant_scope("update_platform_model"):
            await _persist()
    else:
        await _persist()
    return (await _serialize_models_batch(db, [model], actor=actor))[0]


async def deactivate_model(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    body: ModelMigrationIn | None = None,
    *,
    expected_version: int,
    actor: RequestActorContext | None = None,
) -> ModelDeactivateOut:
    """单事务原子迁移全部模型引用并停用模型。"""
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    if model.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="模型版本已变化，请刷新后重试")

    refs_by_model, agents_by_id, model_agent_usages = await _scan_references_for_models(
        db,
        [model],
        cross_tenant=model.tenant_id is None,
        filter_tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
    )
    model_refs = refs_by_model[int(model.id)]
    if model_refs.total_agents > 0 and body is None:
        raise CustomException(
            status_code=409,
            error_code="MODEL_IN_USE",
            detail="模型仍被 Agent 引用且未提供迁移策略",
            data=model_refs.model_dump(mode="json"),
        )

    migrations = {int(model.id): body} if body is not None else {}
    migrated_agents, cleared_slots, updated_projects, updated_spaces, updated_automations = await _migrate_models_in_tx(
        db,
        [model],
        excluded_model_ids={int(model.id)},
        migrations_by_model_id=migrations,
        agents_by_id=agents_by_id,
        model_agent_usages=model_agent_usages,
        actor=actor,
        actor_id=actor_id,
    )

    model.status = 0
    model.version += 1
    if model.tenant_id is None:
        with system_cross_tenant_scope("deactivate_platform_model"):
            audit(db, "model.deactivated", actor_id=actor_id, target_id=model.id, tenant_id=None)
            await commit_catalog(db)
    else:
        audit(db, "model.deactivated", actor_id=actor_id, target_id=model.id)
        await commit_catalog(db)

    return ModelDeactivateOut(
        model_id=model.id,
        status=0,
        migrated_agents=migrated_agents,
        cleared_slots=cleared_slots,
        updated_projects=updated_projects,
        updated_spaces=updated_spaces,
        updated_automations=updated_automations,
    )


async def delete_model(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    *,
    expected_version: int,
    migration: ModelMigrationIn | None = None,
    actor: RequestActorContext | None = None,
) -> ModelDeactivateOut:
    """删除逻辑模型；若存在 Agent 引用须传入 migration 原子迁移，否则抛 409 MODEL_IN_USE 附带引用摘要。"""
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    if model.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="模型版本已变化，请刷新后重试")

    refs_by_model, agents_by_id, model_agent_usages = await _scan_references_for_models(
        db,
        [model],
        cross_tenant=model.tenant_id is None,
        filter_tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
    )
    model_refs = refs_by_model[int(model.id)]
    if model_refs.total_agents > 0 and migration is None:
        raise CustomException(
            status_code=409,
            error_code="MODEL_IN_USE",
            detail="模型仍被 Agent 引用（默认、摘要或备选模型），请传入迁移策略或先更换",
            data=model_refs.model_dump(mode="json"),
        )

    migrations = {int(model.id): migration} if migration is not None else {}
    migrated_agents, cleared_slots, updated_projects, updated_spaces, updated_automations = await _migrate_models_in_tx(
        db,
        [model],
        excluded_model_ids={int(model.id)},
        migrations_by_model_id=migrations,
        agents_by_id=agents_by_id,
        model_agent_usages=model_agent_usages,
        actor=actor,
        actor_id=actor_id,
    )

    model.is_deleted = model.id
    model.status = 0
    model.published_version = None
    model.published_snapshot = None
    model.version += 1
    model.external_id = f"deleted_{model.id}_{model.external_id}"[:255]

    async def _finalize_delete() -> None:
        await revoke_all_grants_for_resource(db, resource_type=ResourceType.MODEL, resource_id=int(model.id))
        audit(db, "model.deleted", actor_id=actor_id, target_id=model.id, tenant_id=model.tenant_id)
        await db.commit()

    if model.tenant_id is None:
        with system_cross_tenant_scope("delete_platform_model"):
            await _finalize_delete()
    else:
        await _finalize_delete()

    return ModelDeactivateOut(
        model_id=model.id,
        status=0,
        migrated_agents=migrated_agents,
        cleared_slots=cleared_slots,
        updated_projects=updated_projects,
        updated_spaces=updated_spaces,
        updated_automations=updated_automations,
    )


def _resolve_slot_tenant_id(tenant_id: int | None) -> int:
    if tenant_id is not None:
        return int(tenant_id)
    scope = get_tenant_scope()
    if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None:
        return scope.tenant_id
    return 0


async def get_model_defaults(db: AsyncSession, *, tenant_id: int | None = None) -> ModelDefaultsOut:
    tid = _resolve_slot_tenant_id(tenant_id)
    candidates = (tid, 0) if tid != 0 else (0,)
    rows = (
        await db.execute(
            select(
                ModelDefaultSlotBinding.tenant_id,
                ModelDefaultSlotBinding.slot,
                ModelDefaultSlotBinding.model_id,
            ).where(ModelDefaultSlotBinding.tenant_id.in_(candidates))
        )
    ).all()
    mapping: dict[str, int] = {}
    matched_tid: dict[str, int] = {}
    for row_tid, slot, model_id in rows:
        if slot not in mapping or (int(row_tid) == tid and matched_tid.get(slot) != tid):
            mapping[slot] = int(model_id)
            matched_tid[slot] = int(row_tid)
    return ModelDefaultsOut(
        chat_default=mapping.get(ModelDefaultSlot.CHAT.value),
        summary_default=mapping.get(ModelDefaultSlot.SUMMARY.value),
        embedding_default=mapping.get(ModelDefaultSlot.EMBEDDING.value),
        rerank_default=mapping.get(ModelDefaultSlot.RERANK.value),
    )


async def update_model_defaults(
    db: AsyncSession,
    actor_id: int,
    body: ModelDefaultsUpdateIn,
    *,
    tenant_id: int | None = None,
    is_platform_admin: bool = False,
    actor: RequestActorContext | None = None,
) -> ModelDefaultsOut:
    effective_platform_admin = is_platform_admin or bool(actor is not None and actor.is_platform_admin)
    if tenant_id is not None:
        target_tenant_id = int(tenant_id)
        if target_tenant_id == 0 and not effective_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可修改平台全局默认槽位")
    else:
        target_tenant_id = _resolve_slot_tenant_id(actor.tenant_id if actor is not None else None)

    fields = body.model_fields_set
    now = shanghai_now(naive=True)
    for slot in ModelDefaultSlot:
        if slot.value not in fields:
            continue
        target_model_id = getattr(body, slot.value)
        if target_model_id is None:
            await db.execute(
                delete(ModelDefaultSlotBinding).where(
                    ModelDefaultSlotBinding.tenant_id == target_tenant_id,
                    ModelDefaultSlotBinding.slot == slot.value,
                )
            )
            audit(db, "model.default_cleared", actor_id=actor_id, subject=slot.value)
            continue
        model = await get_model_or_404(db, target_model_id)
        if model.tenant_id is None and not effective_platform_admin and target_tenant_id > 0:
            granted = await load_platform_granted_model_ids(db, target_tenant_id, [int(model.id)])
            if int(model.id) not in granted:
                raise CustomException(status_code=403, error_code="FORBIDDEN", detail="当前租户尚未获得该平台模型的使用授权")
        provider = await db.get(ProviderConnection, model.provider_id)
        if model.status != 1 or provider is None or provider.is_deleted != 0 or provider.status != 1:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或所属通道不可用的模型不能设为默认")
        expected_kind = _SLOT_ALLOWED_KINDS[slot]
        if ModelKind(model.model_kind) != expected_kind:
            raise CustomException(
                status_code=409,
                error_code="MODEL_KIND_MISMATCH",
                detail=f"默认槽位 {slot.value} 仅允许绑定 {expected_kind.value} 类型模型",
            )
        notice = model_availability_notice(model)
        if notice:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail=notice)
        existing = await db.get(ModelDefaultSlotBinding, (target_tenant_id, slot.value))
        if existing is None:
            db.add(
                ModelDefaultSlotBinding(
                    tenant_id=target_tenant_id,
                    slot=slot.value,
                    model_id=model.id,
                    updated_by=actor_id,
                    updated_at=now,
                )
            )
        else:
            existing.model_id = model.id
            existing.updated_by = actor_id
            existing.updated_at = now
        audit(db, "model.default_changed", actor_id=actor_id, target_id=model.id, subject=slot.value)
    await commit_catalog(db)
    return await get_model_defaults(db, tenant_id=target_tenant_id)


async def run_model_probe(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    *,
    actor: RequestActorContext | None = None,
) -> ModelTestOut:
    """执行轻量模型连通性探测（HTTP 期间不持有 DB 事务），仅记录可用性与探测状态，严禁覆写或清空 capability_overrides。"""
    model = await get_model_or_404(db, model_id)
    _require_can_mutate_asset(model.tenant_id, actor, asset_label="逻辑模型")
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或所属通道不可用的模型不能探测")

    target = build_model_target(model, provider)
    external_id = model.external_id
    model_kind = model.model_kind
    provider_id = provider.id
    provider_fingerprint = (provider.base_url, provider.kind)
    snapshot = (model.id, model.version)
    is_platform_model = model.tenant_id is None
    await db.rollback()

    result = await probe_model(target=target)

    async def _persist_probe() -> None:
        persisted = await db.get(ModelCatalog, model_id)
        persisted_provider = await db.get(ProviderConnection, provider_id)
        if (
            persisted is None
            or persisted_provider is None
            or persisted.provider_id != provider_id
            or persisted.is_deleted != 0
            or persisted_provider.is_deleted != 0
            or persisted.status != 1
            or persisted_provider.status != 1
            or persisted.external_id != external_id
            or persisted.model_kind != model_kind
            or (persisted_provider.base_url, persisted_provider.kind) != provider_fingerprint
        ):
            raise CustomException(status_code=409, error_code="MODEL_CONCURRENTLY_CHANGED", detail="探测期间模型配置已变更，请重试")

        await record_model_availability(
            db,
            persisted,
            failure=None if result.available else result.failure,
            available=result.available,
            upstream_status_code=result.upstream_status_code,
            snapshot=snapshot,
        )
        await db.refresh(persisted)
        persisted.probe_status = ModelProbeStatus.VERIFIED.value if result.available else ModelProbeStatus.FAILED.value
        if result.embedding_dimensions and persisted.embedding_dimensions is None:
            persisted.embedding_dimensions = result.embedding_dimensions
        if persisted.availability_checked_at is None:
            persisted.availability_checked_at = shanghai_now(naive=True)

        audit(db, "model.probed", actor_id=actor_id, target_id=persisted.id, tenant_id=persisted.tenant_id)
        await db.commit()

    if is_platform_model:
        with system_cross_tenant_scope("probe_platform_model"):
            await _persist_probe()
    else:
        await _persist_probe()
    return result


async def _validate_model_grant_target(
    db: AsyncSession,
    tenant_id: int | None,
    resource_id: str,
) -> bool:
    """校验模型授权目标：租户自建模型仅限本租户授权，平台统发共享模型在租户内二次分发前必须已获平台层授权。"""
    if not str(resource_id).isdecimal():
        return False
    model = await db.scalar(
        select(ModelCatalog).where(
            ModelCatalog.id == int(resource_id),
            ModelCatalog.is_deleted == 0,
            ModelCatalog.status == 1,
        )
    )
    if model is None:
        return False
    if model.tenant_id is not None:
        return tenant_id is not None and int(model.tenant_id) == int(tenant_id)
    if tenant_id is None:
        return True
    granted = await load_platform_granted_model_ids(db, int(tenant_id), [int(model.id)])
    return int(model.id) in granted


def _hash_snapshot(snapshot: Mapping[str, Any]) -> str:
    canonical = json.dumps(snapshot, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class ModelPublicationAdapter:
    """逻辑模型发布生命周期适配器（向治理层暴露只读元数据、快照冻结、发布提交、下架清空与依赖告警）。"""

    async def inspect_asset(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> AssetPublicationMeta | None:
        model = await db.scalar(
            select(ModelCatalog).where(
                ModelCatalog.id == int(resource_id),
                ModelCatalog.is_deleted == 0,
            )
        )
        if model is None:
            return None
        provider = await db.scalar(
            select(ProviderConnection).where(
                ProviderConnection.id == model.provider_id,
                ProviderConnection.is_deleted == 0,
            )
        )
        enabled = bool(model.status == 1 and provider is not None and provider.status == 1)
        is_publishable = True
        non_publishable_reason: str | None = None
        if model.status != 1:
            is_publishable = False
            non_publishable_reason = "模型已停用，无法发布"
        elif provider is None or provider.status != 1:
            is_publishable = False
            non_publishable_reason = "所属推理通道不存在或已停用，无法发布"
        elif model.availability_failure is not None:
            is_publishable = False
            non_publishable_reason = model_availability_notice(model) or "模型存在访问故障，无法发布"

        published_ver = int(model.published_version) if model.published_version is not None else None
        has_unpublished = bool(published_ver is not None and int(model.version) > published_ver)
        return AssetPublicationMeta(
            resource_type=ResourceType.MODEL.value,
            resource_id=int(model.id),
            tenant_id=int(model.tenant_id) if model.tenant_id is not None else None,
            owner_id=int(model.creator_id),
            name=model.display_name,
            current_version=int(model.version),
            published_version=published_ver,
            has_unpublished_changes=has_unpublished,
            enabled=enabled,
            has_scripts=False,
            is_publishable=is_publishable,
            non_publishable_reason=non_publishable_reason,
        )

    async def capture_publish_snapshot(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> tuple[int, dict[str, Any], str]:
        model = await get_model_or_404(db, int(resource_id))
        provider = await db.scalar(
            select(ProviderConnection).where(
                ProviderConnection.id == model.provider_id,
                ProviderConnection.is_deleted == 0,
            )
        )
        prov_kind = provider.kind if provider is not None else ProviderKind.OPENAI_CHAT
        snapshot: dict[str, Any] = {
            "model_id": int(model.id),
            "provider_id": int(model.provider_id),
            "provider_kind": str(prov_kind),
            "external_id": model.external_id,
            "display_name": model.display_name,
            "model_kind": str(model.model_kind),
            "native_capabilities": native_capabilities(model, provider_kind=prov_kind),
            "capability_overrides": dict(model.capability_overrides or {}),
            "effective_capabilities": effective_capabilities(model, provider_kind=prov_kind),
            "context_window": model.context_window,
            "standard_model": model.standard_model,
            "max_output_tokens": model.max_output_tokens,
            "embedding_dimensions": model.embedding_dimensions,
            "dialect_config": dict(model.dialect_config or {}),
        }
        return int(model.version), snapshot, _hash_snapshot(snapshot)

    async def commit_publication(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_version: int,
        snapshot: dict[str, Any] | None,
        snapshot_sha256: str | None,
    ) -> int:
        model = await get_model_or_404(db, int(resource_id))
        if snapshot is None:
            ver, captured, _digest = await self.capture_publish_snapshot(db, int(resource_id))
            effective_snapshot = captured
            effective_version = int(target_version or ver)
        else:
            if snapshot_sha256 is not None and _hash_snapshot(snapshot) != snapshot_sha256:
                raise CustomException(
                    status_code=409,
                    error_code="SNAPSHOT_MISMATCH",
                    detail="发布快照摘要校验不一致，已中止提交",
                )
            effective_snapshot = dict(snapshot)
            effective_version = int(target_version)

        model.published_version = effective_version
        model.published_snapshot = effective_snapshot
        if model.tenant_id is None:
            with system_cross_tenant_scope("commit_platform_model_publication"):
                await db.flush()
        else:
            await db.flush()
        return effective_version

    async def clear_publication(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> None:
        model = await db.scalar(
            select(ModelCatalog).where(
                ModelCatalog.id == int(resource_id),
                ModelCatalog.is_deleted == 0,
            )
        )
        if model is None:
            return
        model.published_version = None
        model.published_snapshot = None
        if model.tenant_id is None:
            with system_cross_tenant_scope("clear_platform_model_publication"):
                await db.flush()
        else:
            await db.flush()

    async def inspect_publish_dependencies(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_tenant_id: int | None,
        grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        del target_tenant_id, grants
        model = await db.scalar(
            select(ModelCatalog).where(
                ModelCatalog.id == int(resource_id),
                ModelCatalog.is_deleted == 0,
            )
        )
        if model is None:
            return []
        warnings: list[dict[str, Any]] = []
        if model.probe_status != ModelProbeStatus.VERIFIED.value:
            warnings.append(
                {
                    "code": "MODEL_NOT_PROBED",
                    "severity": "warning",
                    "resource_type": ResourceType.MODEL.value,
                    "resource_id": int(model.id),
                    "message": "该模型尚未通过连通性探测，建议先执行探测确认连通后再对外发布",
                }
            )
        if model.availability_failure is not None:
            warnings.append(
                {
                    "code": "MODEL_AVAILABILITY_FAILURE",
                    "severity": "warning",
                    "resource_type": ResourceType.MODEL.value,
                    "resource_id": int(model.id),
                    "message": model_availability_notice(model) or "模型存在访问故障",
                }
            )
        return warnings


def register_provider_governance_plugins() -> None:
    """注册模型与供应商域的资源授权目标校验与发布生命周期适配器钩子（API 与 Worker 对称调用）。"""
    register_grant_target_validator(ResourceType.MODEL.value, _validate_model_grant_target)
    register_asset_publication_adapter(ResourceType.MODEL.value, ModelPublicationAdapter())
