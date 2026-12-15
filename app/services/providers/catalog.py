# -*- coding: utf-8 -*-
"""内网与云端供应商连接、逻辑模型目录、多槽位默认模型、能力配置与连通性探测领域服务（v2）。"""

from collections.abc import Sequence
from typing import Any

from pydantic import SecretStr
from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_provider_credentials, encrypt_provider_credentials
from app.core.custom_exception import CustomException
from app.core.enums.governance import ResourceType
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
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ProviderConnection
from app.schemas.provider import (
    ConnectionTestOut,
    DiscoveredModelOut,
    ModelCreateIn,
    ModelDefaultsOut,
    ModelDefaultsUpdateIn,
    ModelDiscoveryOut,
    ModelImportIn,
    ModelImportOut,
    ModelOut,
    ModelPageOut,
    ModelTestOut,
    ModelUpdateIn,
    ProviderCreateIn,
    ProviderKindOut,
    ProviderOut,
    ProviderPageOut,
    ProviderUpdateIn,
    StandardModelOut,
)
from app.services.auth.grants import (
    GrantPrincipalContext,
    authorized_resource_ids_subquery,
    has_resource_grant,
    principal_context_from_actor,
    resolve_principal_context,
)
from app.services.auth.hooks import register_grant_target_validator
from app.services.auth.identity import audit
from app.services.providers.availability import (
    check_model_eligibility,
    effective_capabilities,
    load_default_slots_by_model,
    model_availability_notice,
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


def _default_capabilities_for_kind(model_kind: ModelKind | str) -> list[str]:
    kind = ModelKind(model_kind)
    if kind == ModelKind.EMBEDDING:
        return [ModelCapability.EMBEDDING.value]
    if kind == ModelKind.RERANK:
        return [ModelCapability.RERANK.value]
    return [ModelCapability.TEXT.value, ModelCapability.STREAMING.value, ModelCapability.TOOLS.value]


def _normalize_capabilities(
    raw: Sequence[ModelCapability | str] | None,
    *,
    fallback_kind: ModelKind | str,
) -> list[str]:
    if raw is None:
        return _default_capabilities_for_kind(fallback_kind)
    deduped = {ModelCapability(cap).value for cap in raw}
    return [cap.value for cap in ModelCapability if cap.value in deduped]


def _normalize_overrides(raw: dict[ModelCapability, bool] | dict[str, bool] | None) -> dict[str, bool]:
    if not raw:
        return {}
    return {ModelCapability(k).value: bool(v) for k, v in raw.items()}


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


async def _find_referencing_agent(db: AsyncSession, model_ids: Sequence[int]) -> int | None:
    """检查是否有未删除 Agent 通过默认模型、摘要模型或备选模型列表引用了指定模型。"""
    target_ids = {int(mid) for mid in model_ids if mid}
    if not target_ids:
        return None
    direct_agent_id = await db.scalar(
        select(AgentConfig.id)
        .where(
            AgentConfig.is_deleted == 0,
            or_(
                AgentConfig.default_model_id.in_(target_ids),
                AgentConfig.summary_model_id.in_(target_ids),
            ),
        )
        .limit(1)
    )
    if direct_agent_id is not None:
        return int(direct_agent_id)
    rows = (
        await db.execute(
            select(AgentConfig.id, AgentConfig.fallback_model_ids).where(
                AgentConfig.is_deleted == 0,
                AgentConfig.fallback_model_ids.is_not(None),
            )
        )
    ).all()
    for agent_id, fallbacks in rows:
        if isinstance(fallbacks, list) and any(
            isinstance(fid, int) and not isinstance(fid, bool) and fid in target_ids for fid in fallbacks
        ):
            return int(agent_id)
    return None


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


async def create_provider(db: AsyncSession, actor_id: int, body: ProviderCreateIn) -> ProviderOut:
    name = body.name.strip()
    auth_config = _validate_auth_config(body.auth_config)
    provider = ProviderConnection(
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
    await flush_catalog(db)
    audit(db, "provider.created", actor_id=actor_id, target_id=provider.id)
    await commit_catalog(db)
    await db.refresh(provider)
    return ProviderOut.model_validate(provider)


async def list_providers(
    db: AsyncSession,
    *,
    page: int = 1,
    page_size: int = 20,
    kind: ProviderKind | None = None,
    status: int | None = None,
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
        items=[ProviderOut.model_validate(row) for row in rows],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def get_provider_detail(db: AsyncSession, provider_id: int) -> ProviderOut:
    provider = await get_provider_or_404(db, provider_id)
    return ProviderOut.model_validate(provider)


async def update_provider(
    db: AsyncSession,
    provider_id: int,
    actor_id: int,
    body: ProviderUpdateIn,
    *,
    expected_version: int,
) -> ProviderOut:
    provider = await get_provider_or_404(db, provider_id)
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

    affected_model_ids = list(
        (
            await db.scalars(
                select(ModelCatalog.id).where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0)
            )
        ).all()
    )

    if "status" in fields and body.status == 0 and affected_model_ids:
        if provider.tenant_id is None:
            with system_cross_tenant_scope("provider_model_ref_check"):
                ref_agent = await _find_referencing_agent(db, affected_model_ids)
        else:
            ref_agent = await _find_referencing_agent(db, affected_model_ids)
        if ref_agent is not None:
            raise CustomException(
                status_code=409,
                error_code="PROVIDER_IN_USE",
                detail="通道下模型仍被 Agent 引用（默认、摘要或备选模型），请先更换后再停用",
            )

    provider.version += 1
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
    audit(db, "provider.updated", actor_id=actor_id, target_id=provider.id)
    await commit_catalog(db)
    await db.refresh(provider)
    get_provider_client_pool().invalidate(provider.id)
    return ProviderOut.model_validate(provider)


async def delete_provider(db: AsyncSession, provider_id: int, actor_id: int, *, expected_version: int) -> None:
    provider = await get_provider_or_404(db, provider_id)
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
    audit(db, "provider.deleted", actor_id=actor_id, target_id=provider.id)
    await db.commit()
    get_provider_client_pool().invalidate(provider.id)


async def test_provider_connection(db: AsyncSession, provider_id: int, actor_id: int) -> ConnectionTestOut:
    provider = await get_provider_or_404(db, provider_id)
    provider_snapshot = _snapshot_provider(provider)
    await db.rollback()
    result = await probe_provider(provider_snapshot)
    audit(db, "provider.tested", actor_id=actor_id, target_id=provider_id)
    await db.commit()
    return result


async def discover_provider_models(db: AsyncSession, provider_id: int) -> ModelDiscoveryOut:
    provider = await get_provider_or_404(db, provider_id)
    provider_snapshot = _snapshot_provider(provider)
    await db.rollback()
    probe = await probe_provider(provider_snapshot)
    existing_ids: set[str] = set()
    if probe.models:
        existing_ids = set(
            await db.scalars(
                select(ModelCatalog.external_id).where(
                    ModelCatalog.provider_id == provider_id,
                    ModelCatalog.external_id.in_(probe.models),
                    ModelCatalog.is_deleted == 0,
                )
            )
        )
    items: list[DiscoveredModelOut] = []
    for model_id in probe.models:
        items.append(
            DiscoveredModelOut(
                external_id=model_id,
                display_name=probe.model_names.get(model_id, model_id)[:128],
                inferred_kind=infer_model_kind(model_id),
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


async def _serialize_models_batch(
    db: AsyncSession,
    models: Sequence[ModelCatalog],
    *,
    eligibility_map: dict[int, tuple[bool, Any, str | None]] | None = None,
) -> list[ModelOut]:
    model_list = list(models)
    if not model_list:
        return []
    ids = [m.id for m in model_list]
    provider_ids = sorted({m.provider_id for m in model_list if m.provider_id})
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
        providers_by_id = {p.id: p for p in prov_rows}
    slots_map = await load_default_slots_by_model(db, ids)
    results: list[ModelOut] = []
    for model in model_list:
        prov = providers_by_id.get(model.provider_id)
        elig = eligibility_map.get(model.id) if eligibility_map is not None else None
        verified = [ModelCapability(c) for c in (model.verified_capabilities or ())]
        eff = [ModelCapability(c) for c in effective_capabilities(model)]
        overrides = {ModelCapability(k): bool(v) for k, v in (model.capability_overrides or {}).items()}
        out = ModelOut(
            id=model.id,
            provider_id=model.provider_id,
            provider_name=prov.name if prov is not None else None,
            external_id=model.external_id,
            display_name=model.display_name,
            model_kind=ModelKind(model.model_kind),
            verified_capabilities=verified,
            capability_overrides=overrides,
            effective_capabilities=eff,
            capabilities_verified=model.probe_status == ModelProbeStatus.VERIFIED.value,
            probe_status=ModelProbeStatus(model.probe_status or ModelProbeStatus.IDLE.value),
            availability_failure=model.availability_failure,
            availability_checked_at=model.availability_checked_at,
            context_window=model.context_window,
            standard_model=model.standard_model,
            effective_context_window=resolve_effective_context_window(
                explicit_context_window=model.context_window,
                standard_model=model.standard_model,
                external_id=model.external_id,
            ),
            max_output_tokens=model.max_output_tokens,
            embedding_dimensions=model.embedding_dimensions,
            dialect_config=dict(model.dialect_config or {}),
            supports_reasoning_effort=supports_reasoning_effort(
                resolve_dialect(model.dialect_config),
                provider_kind=(prov.kind if prov is not None else ProviderKind.OPENAI_CHAT),
                external_id=model.external_id,
                has_reasoning=(ModelCapability.REASONING in eff),
            ),
            default_slots=slots_map.get(model.id, []),
            selectable=elig[0] if elig is not None else None,
            reason=elig[1] if elig is not None else None,
            notice=elig[2] if elig is not None else model_availability_notice(model),
            status=model.status,
            creator_id=model.creator_id,
            version=model.version,
            created_at=model.create_time,
            updated_at=model.update_time,
        )
        results.append(out)
    return results


async def create_model(db: AsyncSession, actor_id: int, body: ModelCreateIn) -> ModelOut:
    provider = await get_provider_or_404(db, body.provider_id)
    standard_model = _validate_standard_model_or_422(body.standard_model)
    model = ModelCatalog(
        provider_id=provider.id,
        external_id=body.external_id.strip(),
        display_name=body.display_name.strip(),
        model_kind=body.model_kind,
        verified_capabilities=_normalize_capabilities(body.capabilities, fallback_kind=body.model_kind),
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
    await flush_catalog(db)
    audit(db, "model.created", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    return (await _serialize_models_batch(db, [model]))[0]


async def import_models(db: AsyncSession, actor_id: int, body: ModelImportIn) -> ModelImportOut:
    provider = await get_provider_or_404(db, body.provider_id)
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
            provider_id=provider.id,
            external_id=item.external_id,
            display_name=item.display_name or item.external_id[:128],
            model_kind=item.model_kind,
            verified_capabilities=_normalize_capabilities(item.capabilities, fallback_kind=item.model_kind),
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
        await flush_catalog(db)
        for model in created_models:
            audit(db, "model.imported", actor_id=actor_id, target_id=model.id)
        created_ids = [model.id for model in created_models]
        await commit_catalog(db)
        refreshed = list(
            (await db.scalars(select(ModelCatalog).where(ModelCatalog.id.in_(created_ids)).order_by(ModelCatalog.id))).all()
        )
        by_id = {m.id: m for m in refreshed}
        created_models = [by_id[mid] for mid in created_ids if mid in by_id]
    serialized = await _serialize_models_batch(db, created_models)
    return ModelImportOut(created=serialized, skipped_existing=skipped_existing)


async def list_models(
    db: AsyncSession,
    *,
    is_admin: bool,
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
    """统一模型目录查询：管理员可查全量目录，租户内查询对平台共享模型强制校验 ResourceGrant(resource_type='model')。"""
    effective_usable = usable or not is_admin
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
    elif resolved_tid is not None and not is_admin:
        ctx = GrantPrincipalContext(tenant_id=resolved_tid, user_id=0)
    if ctx is not None and not ctx.is_platform_admin:
        granted_models_subq = authorized_resource_ids_subquery(ctx, ResourceType.MODEL)
        conditions.append(
            or_(
                ModelCatalog.tenant_id.is_not(None),
                ModelCatalog.id.in_(granted_models_subq),
            )
        )
    if model_kind is not None:
        conditions.append(ModelCatalog.model_kind == model_kind)
    elif effective_usable:
        conditions.append(ModelCatalog.model_kind == ModelKind.CHAT)
    if effective_usable:
        conditions.append(ModelCatalog.status == 1)
    elif status is not None:
        conditions.append(ModelCatalog.status == status)
    if provider_id is not None:
        conditions.append(ModelCatalog.provider_id == provider_id)
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        conditions.append(or_(ModelCatalog.display_name.ilike(pattern), ModelCatalog.external_id.ilike(pattern)))

    if not effective_usable:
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
                items=await _serialize_models_batch(db, rows),
                total=int(total or 0),
                page=page,
                page_size=page_size,
            )
        all_rows = list((await db.scalars(select(ModelCatalog).where(*conditions).order_by(ModelCatalog.id))).all())
        cap_filtered = [m for m in all_rows if capability.value in effective_capabilities(m)]
        sliced = cap_filtered[(page - 1) * page_size : page * page_size]
        return ModelPageOut(
            items=await _serialize_models_batch(db, sliced),
            total=len(cap_filtered),
            page=page,
            page_size=page_size,
        )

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
    chat_default_id = await resolve_default_slot_model_id(db, ModelDefaultSlot.CHAT)
    cap_tokens = required_max_output_tokens if required_max_output_tokens is not None else default_max_output_tokens
    filtered: list[ModelCatalog] = []
    elig_map: dict[int, tuple[bool, Any, str | None]] = {}
    for model, prov in rows:
        eff_caps = effective_capabilities(model)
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
            elig_map[model.id] = (True, None, None)
        else:
            elig_map[model.id] = (False, issue[0], issue[1])
    filtered.sort(key=lambda m: (0 if m.id == chat_default_id else 1, 0 if elig_map[m.id][0] else 1, m.id))
    total_usable = len(filtered)
    sliced = filtered[(page - 1) * page_size : page * page_size]
    return ModelPageOut(
        items=await _serialize_models_batch(db, sliced, eligibility_map=elig_map),
        total=total_usable,
        page=page,
        page_size=page_size,
    )


async def get_model_detail(db: AsyncSession, model_id: int) -> ModelOut:
    model = await get_model_or_404(db, model_id)
    return (await _serialize_models_batch(db, [model]))[0]


async def update_model(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    body: ModelUpdateIn,
    *,
    expected_version: int,
) -> ModelOut:
    model = await get_model_or_404(db, model_id)
    if model.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="模型版本已变化，请刷新后重试")
    fields = body.model_fields_set
    previous_identity = (model.provider_id, model.external_id, model.model_kind)

    disabling_or_breaking = ("status" in fields and body.status == 0) or bool(fields & {"model_kind", "context_window"})
    if "capabilities" in fields and body.capabilities is not None:
        if model.model_kind == ModelKind.CHAT and ModelCapability.TEXT not in body.capabilities:
            disabling_or_breaking = True
    if "capability_overrides" in fields and body.capability_overrides is not None:
        if body.capability_overrides.get(ModelCapability.TEXT) is False:
            disabling_or_breaking = True
    if disabling_or_breaking:
        if model.tenant_id is None:
            with system_cross_tenant_scope("provider_model_ref_check"):
                ref_agent = await _find_referencing_agent(db, [model.id])
        else:
            ref_agent = await _find_referencing_agent(db, [model.id])
        if ref_agent is not None:
            raise CustomException(
                status_code=409,
                error_code="MODEL_IN_USE",
                detail="模型仍被 Agent 引用（默认、摘要或备选模型），请先更换",
            )

    if "provider_id" in fields:
        if body.provider_id is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="所属通道不能为空")
        await get_provider_or_404(db, body.provider_id)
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
    if "capabilities" in fields:
        if body.capabilities is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="能力列表不能为 null")
        model.verified_capabilities = _normalize_capabilities(body.capabilities, fallback_kind=model.model_kind)
    elif model.model_kind != previous_identity[2]:
        model.verified_capabilities = _default_capabilities_for_kind(model.model_kind)
    if "capability_overrides" in fields:
        if body.capability_overrides is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="能力覆写不能为 null")
        model.capability_overrides = _normalize_overrides(body.capability_overrides)

    if (model.provider_id, model.external_id, model.model_kind) != previous_identity:
        model.probe_status = ModelProbeStatus.IDLE.value
        model.availability_failure = None
        model.availability_checked_at = None

    if model.status == 0:
        slot_del = delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.model_id == model.id)
        if model.tenant_id is not None:
            slot_del = slot_del.where(ModelDefaultSlotBinding.tenant_id == model.tenant_id)
        await db.execute(slot_del)
    model.version += 1
    audit(db, "model.updated", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    return (await _serialize_models_batch(db, [model]))[0]


async def delete_model(db: AsyncSession, model_id: int, actor_id: int, *, expected_version: int) -> None:
    model = await get_model_or_404(db, model_id)
    if model.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="模型版本已变化，请刷新后重试")
    if model.tenant_id is None:
        with system_cross_tenant_scope("provider_model_ref_check"):
            ref_agent = await _find_referencing_agent(db, [model.id])
    else:
        ref_agent = await _find_referencing_agent(db, [model.id])
    if ref_agent is not None:
        raise CustomException(
            status_code=409,
            error_code="MODEL_IN_USE",
            detail="模型仍被 Agent 引用（默认、摘要或备选模型），请先更换",
        )
    model.is_deleted = model.id
    model.status = 0
    model.version += 1
    model.external_id = f"deleted_{model.id}_{model.external_id}"[:255]
    slot_del = delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.model_id == model.id)
    if model.tenant_id is not None:
        slot_del = slot_del.where(ModelDefaultSlotBinding.tenant_id == model.tenant_id)
    await db.execute(slot_del)
    audit(db, "model.deleted", actor_id=actor_id, target_id=model.id)
    await db.commit()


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
) -> ModelDefaultsOut:
    if tenant_id is not None:
        target_tenant_id = int(tenant_id)
        if target_tenant_id == 0 and not is_platform_admin:
            raise CustomException(status_code=403, error_code="FORBIDDEN", detail="仅平台超级管理员可修改平台全局默认槽位")
    else:
        target_tenant_id = _resolve_slot_tenant_id(None)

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
) -> ModelTestOut:
    """执行轻量模型连通性探测（HTTP 期间不持有 DB 事务），记录可用性状态与延迟诊断。"""
    model = await get_model_or_404(db, model_id)
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或所属通道不可用的模型不能探测")

    target = build_model_target(model, provider)
    external_id = model.external_id
    model_kind = model.model_kind
    provider_id = provider.id
    provider_fingerprint = (provider.base_url, provider.kind)
    snapshot = (model.id, model.version)
    await db.rollback()

    result = await probe_model(target=target)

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
    if result.available:
        confirmed = list(effective_capabilities(persisted))
        overrides = persisted.capability_overrides or {}
        if (
            ModelKind(persisted.model_kind) == ModelKind.CHAT
            and (result.reasoning_detected or (result.reasoning_tokens is not None and result.reasoning_tokens > 0))
            and overrides.get(ModelCapability.REASONING.value) is not False
            and ModelCapability.REASONING.value not in confirmed
        ):
            confirmed.append(ModelCapability.REASONING.value)
        persisted.verified_capabilities = _normalize_capabilities(confirmed, fallback_kind=persisted.model_kind)
        persisted.capability_overrides = {}
    if result.embedding_dimensions and persisted.embedding_dimensions is None:
        persisted.embedding_dimensions = result.embedding_dimensions
    if persisted.availability_checked_at is None:
        persisted.availability_checked_at = shanghai_now(naive=True)

    audit(db, "model.probed", actor_id=actor_id, target_id=persisted.id)
    await db.commit()
    return result


async def _validate_model_grant_target(
    db: AsyncSession,
    tenant_id: int | None,
    resource_id: str,
) -> bool:
    """校验模型授权目标：租户自建模型仅限本租户授权，平台统发共享模型（tenant_id IS NULL）在租户内二次分发前必须已获平台级授权。"""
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
        return tenant_id is not None and model.tenant_id == tenant_id
    # 平台统发共享模型（model.tenant_id IS NULL）：
    # 1) 平台管理员签发 tenant_id=None 的平台级授权直接放行；
    # 2) 租户内二次分发（tenant_id is not None）必须该租户本身已获得平台签发的 MODEL 授权，防止租户管理员自授未授权平台模型。
    if tenant_id is None:
        return True
    tenant_ctx = GrantPrincipalContext(tenant_id=tenant_id, user_id=0, is_platform_admin=False)
    return await has_resource_grant(db, tenant_ctx, ResourceType.MODEL, model.id)


def register_provider_governance_plugins() -> None:
    """注册模型与供应商域的资源授权目标校验钩子（API 与 Worker 对称调用）。"""
    register_grant_target_validator(ResourceType.MODEL.value, _validate_model_grant_target)
