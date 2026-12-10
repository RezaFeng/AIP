# -*- coding: utf-8 -*-
"""内网供应商连接、逻辑模型、物理节点副本池、多槽位默认模型与探测的领域服务（v2）。"""

from collections.abc import Sequence
from typing import Any

from pydantic import SecretStr
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_provider_credentials, encrypt_provider_credentials
from app.core.custom_exception import CustomException
from app.core.enums.model import (
    ModelCapability,
    ModelDefaultSlot,
    ModelKind,
    ModelProbeFailure,
    ProviderAuthType,
    ProviderKind,
)
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ModelDefaultSlotBinding, ModelEndpoint, ProviderConnection
from app.models.run import ModelCallRecord
from app.schemas.provider import (
    CapabilityTestOut,
    ConnectionTestOut,
    DiscoveredModelOut,
    ModelCallOut,
    ModelCreateIn,
    ModelDefaultsOut,
    ModelDefaultsUpdateIn,
    ModelDiscoveryOut,
    ModelEndpointIn,
    ModelEndpointOut,
    ModelEndpointUpdateIn,
    ModelGatewayCallPageOut,
    ModelImportIn,
    ModelImportOut,
    ModelOut,
    ModelPageOut,
    ModelProbeOut,
    ModelTestOut,
    ModelUpdateIn,
    ProbeCapability,
    ProviderCreateIn,
    ProviderKindOut,
    ProviderOut,
    ProviderPageOut,
    ProviderUpdateIn,
)
from app.services.auth.identity import audit
from app.services.providers.availability import (
    check_model_eligibility,
    load_default_slots_by_model,
    load_primary_endpoints_batch,
    model_availability_notice,
    record_model_availability,
    resolve_primary_endpoint_and_provider,
)
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import infer_model_metadata, validate_base_url, validate_headers
from app.services.providers.gateway import load_model_endpoints
from app.services.providers.probe import probe_capabilities_batch, probe_provider

PROVIDER_KINDS: tuple[ProviderKindOut, ...] = (
    ProviderKindOut(
        kind=ProviderKind.OPENAI_COMPATIBLE,
        display_name="OpenAI 兼容网关",
        description="通用内网 OpenAI 兼容接口（支持自定义鉴权头、HMAC 签名与 OAuth2）",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK, ModelKind.OCR],
        suggested_base_url="http://127.0.0.1:8000/v1",
    ),
    ProviderKindOut(
        kind=ProviderKind.VLLM,
        display_name="vLLM",
        description="高性能开源推理引擎，支持 APC 前缀缓存、原生 JSON Schema 引导解码与 Embedding/Rerank",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK, ModelKind.OCR],
        suggested_base_url="http://127.0.0.1:8000/v1",
    ),
    ProviderKindOut(
        kind=ProviderKind.SGLANG,
        display_name="SGLang",
        description="支持 RadixAttention 前缀树缓存与高速受限解码的推理引擎",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK, ModelKind.OCR],
        suggested_base_url="http://127.0.0.1:30000/v1",
    ),
    ProviderKindOut(
        kind=ProviderKind.MINDIE,
        display_name="华为 MindIE（昇腾 NPU）",
        description="适配昇腾 NPU 的 MindIE OpenAI 兼容服务，内置安全流式与思考标签兼容方言",
        supported_model_kinds=[ModelKind.CHAT, ModelKind.EMBEDDING, ModelKind.RERANK],
        suggested_base_url="http://127.0.0.1:1025/v1",
    ),
    ProviderKindOut(
        kind=ProviderKind.TEI,
        display_name="TEI（Embedding / Rerank）",
        description="Text Embeddings Inference 专用向量化与重排引擎",
        supported_model_kinds=[ModelKind.EMBEDDING, ModelKind.RERANK],
        suggested_base_url="http://127.0.0.1:8080",
    ),
    ProviderKindOut(
        kind=ProviderKind.PADDLEOCR,
        display_name="PaddleOCR",
        description="内网 PaddleOCR / PaddleOCR-VL 文档与版面识别服务",
        supported_model_kinds=[ModelKind.OCR],
        suggested_base_url="http://127.0.0.1:8866",
    ),
)

_SLOT_ALLOWED_KINDS: dict[ModelDefaultSlot, ModelKind] = {
    ModelDefaultSlot.CHAT: ModelKind.CHAT,
    ModelDefaultSlot.SUMMARY: ModelKind.CHAT,
    ModelDefaultSlot.EMBEDDING: ModelKind.EMBEDDING,
    ModelDefaultSlot.RERANK: ModelKind.RERANK,
    ModelDefaultSlot.OCR: ModelKind.OCR,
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
        raise CustomException(status_code=409, error_code="CONFLICT", detail="连接名称、模型 ID 或节点绑定已存在") from None


async def flush_catalog(db: AsyncSession) -> None:
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="CONFLICT", detail="连接名称、模型 ID 或节点绑定已存在") from None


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
        if not isinstance(static_headers, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in static_headers.items()):
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="static_headers 须为字符串键值对象")
        validate_headers(static_headers)
    passthrough = cleaned.get("passthrough_headers")
    if passthrough is not None:
        allowed_sources = {"user_id", "username", "session_id", "thread_id", "run_id", "trace_id"}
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
        verify_ssl=body.verify_ssl,
        ca_bundle_path=(body.ca_bundle_path or "").strip() or None,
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
            select(ProviderConnection).where(*conditions).order_by(ProviderConnection.id).offset((page - 1) * page_size).limit(page_size)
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
        "verify_ssl",
        "status",
    }
    for name in (
        "name",
        "kind",
        "auth_type",
        "connect_timeout_seconds",
        "first_token_timeout_seconds",
        "stream_idle_timeout_seconds",
        "verify_ssl",
        "ca_bundle_path",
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
        elif name == "ca_bundle_path" and isinstance(value, str):
            value = value.strip() or None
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
                select(ModelEndpoint.model_id)
                .where(ModelEndpoint.provider_id == provider.id, ModelEndpoint.is_deleted == 0)
                .distinct()
            )
        ).all()
    )

    if "status" in fields and body.status == 0 and affected_model_ids:
        # 仅当停用该通道后导致某被 Agent 引用的模型无其他启用副本时阻止
        for mid in affected_model_ids:
            linked_agent = await db.scalar(
                select(AgentConfig.id).where(AgentConfig.default_model_id == mid, AgentConfig.is_deleted == 0).limit(1)
            )
            if linked_agent is None:
                continue
            other_ep = await db.scalar(
                select(ModelEndpoint.id)
                .join(ProviderConnection, ProviderConnection.id == ModelEndpoint.provider_id)
                .where(
                    ModelEndpoint.model_id == mid,
                    ModelEndpoint.provider_id != provider.id,
                    ModelEndpoint.is_deleted == 0,
                    ModelEndpoint.enabled.is_(True),
                    ProviderConnection.is_deleted == 0,
                    ProviderConnection.status == 1,
                )
                .limit(1)
            )
            if other_ep is None:
                raise CustomException(status_code=409, error_code="PROVIDER_IN_USE", detail="通道仍被 Agent 引用的模型唯一依赖，请先更换默认模型或添加备选节点")

    provider.version += 1
    await flush_catalog(db)
    if affected_model_ids:
        if endpoint_identity_changed:
            await db.execute(
                update(ModelCatalog)
                .where(ModelCatalog.id.in_(affected_model_ids))
                .values(verified_capabilities=[], capabilities_verified=False, availability_failure=None, availability_checked_at=None)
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
    linked_ep = await db.scalar(select(ModelEndpoint.id).where(ModelEndpoint.provider_id == provider.id, ModelEndpoint.is_deleted == 0).limit(1))
    if linked_ep is not None:
        raise CustomException(status_code=409, error_code="PROVIDER_IN_USE", detail="该连接仍关联模型物理节点，不能删除")
    provider.is_deleted = provider.id
    provider.status = 0
    provider.version += 1
    provider.name_key = f"deleted_{provider.id}_{provider.name_key}"[:128]
    audit(db, "provider.deleted", actor_id=actor_id, target_id=provider.id)
    await db.commit()
    get_provider_client_pool().invalidate(provider.id)


async def test_provider_connection(db: AsyncSession, provider_id: int, actor_id: int) -> ConnectionTestOut:
    provider = await get_provider_or_404(db, provider_id)
    result = await probe_provider(provider)
    audit(db, "provider.tested", actor_id=actor_id, target_id=provider.id)
    await db.commit()
    return result


async def discover_provider_models(db: AsyncSession, provider_id: int) -> ModelDiscoveryOut:
    provider = await get_provider_or_404(db, provider_id)
    probe = await probe_provider(provider)
    existing_ids: set[str] = set()
    if probe.models:
        existing_ids = set(
            await db.scalars(
                select(ModelEndpoint.external_id).where(
                    ModelEndpoint.provider_id == provider_id,
                    ModelEndpoint.external_id.in_(probe.models),
                    ModelEndpoint.is_deleted == 0,
                )
            )
        )
    items: list[DiscoveredModelOut] = []
    for model_id in probe.models:
        inferred_kind, inferred_family = infer_model_metadata(model_id, provider.kind)
        items.append(
            DiscoveredModelOut(
                external_id=model_id,
                display_name=probe.model_names.get(model_id, model_id)[:128],
                inferred_kind=inferred_kind,
                inferred_family=inferred_family,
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


async def _endpoint_counts(db: AsyncSession, model_ids: Sequence[int]) -> dict[int, int]:
    if not model_ids:
        return {}
    rows = (
        await db.execute(
            select(ModelEndpoint.model_id, func.count(ModelEndpoint.id))
            .where(ModelEndpoint.model_id.in_(model_ids), ModelEndpoint.is_deleted == 0, ModelEndpoint.enabled.is_(True))
            .group_by(ModelEndpoint.model_id)
        )
    ).all()
    return {int(mid): int(cnt) for mid, cnt in rows}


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
    counts = await _endpoint_counts(db, ids)
    slots_map = await load_default_slots_by_model(db, ids)
    primaries = await load_primary_endpoints_batch(db, ids, require_enabled=False)
    results: list[ModelOut] = []
    for model in model_list:
        primary = primaries.get(model.id)
        ep, prov = primary if primary is not None else (None, None)
        elig = eligibility_map.get(model.id) if eligibility_map is not None else None
        out = ModelOut(
            id=model.id,
            display_name=model.display_name,
            model_kind=ModelKind(model.model_kind),
            model_family=model.model_family,
            capabilities=list(model.capabilities or ()),
            verified_capabilities=list(model.verified_capabilities or ()),
            capabilities_verified=bool(model.capabilities_verified),
            availability_failure=model.availability_failure,
            availability_checked_at=model.availability_checked_at,
            context_window=model.context_window,
            max_output_tokens=model.max_output_tokens,
            embedding_dimensions=model.embedding_dimensions,
            dialect_config=dict(model.dialect_config or {}),
            default_slots=slots_map.get(model.id, []),
            endpoint_count=counts.get(model.id, 0),
            primary_provider_id=prov.id if prov is not None else None,
            primary_provider_name=prov.name if prov is not None else None,
            primary_external_id=ep.external_id if ep is not None else None,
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
    provider_ids = sorted({ep.provider_id for ep in body.endpoints})
    for pid in provider_ids:
        await get_provider_or_404(db, pid)
    model = ModelCatalog(
        display_name=body.display_name.strip(),
        model_kind=body.model_kind,
        model_family=body.model_family,
        capabilities=list(dict.fromkeys(body.capabilities)),
        verified_capabilities=[],
        capabilities_verified=False,
        context_window=body.context_window,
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
    for ep in body.endpoints:
        db.add(
            ModelEndpoint(
                model_id=model.id,
                provider_id=ep.provider_id,
                external_id=ep.external_id.strip(),
                weight=ep.weight,
                priority=ep.priority,
                max_concurrency=ep.max_concurrency,
                enabled=ep.enabled,
                remark=ep.remark,
                version=1,
                is_deleted=0,
                status=1,
            )
        )
    audit(db, "model.created", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    return (await _serialize_models_batch(db, [model]))[0]


async def import_models(db: AsyncSession, actor_id: int, body: ModelImportIn) -> ModelImportOut:
    await get_provider_or_404(db, body.provider_id)
    external_ids = [item.external_id for item in body.models]
    if len(external_ids) != len(set(external_ids)):
        raise CustomException(status_code=422, error_code="DUPLICATE_EXTERNAL_ID", detail="请求中包含重复模型 ID")
    existing_eps = set(
        await db.scalars(
            select(ModelEndpoint.external_id).where(
                ModelEndpoint.provider_id == body.provider_id,
                ModelEndpoint.external_id.in_(external_ids),
                ModelEndpoint.is_deleted == 0,
            )
        )
    )
    created_models: list[ModelCatalog] = []
    skipped_existing: list[str] = []
    for item in body.models:
        if item.external_id in existing_eps:
            skipped_existing.append(item.external_id)
            continue
        model = ModelCatalog(
            display_name=item.display_name or item.external_id[:128],
            model_kind=item.model_kind,
            model_family=item.model_family,
            capabilities=list(dict.fromkeys(item.capabilities)),
            verified_capabilities=[],
            capabilities_verified=False,
            context_window=item.context_window,
            max_output_tokens=item.max_output_tokens,
            embedding_dimensions=item.embedding_dimensions,
            dialect_config={},
            status=item.status,
            version=1,
            is_deleted=0,
            creator_id=actor_id,
        )
        db.add(model)
        created_models.append((model, item))  # type: ignore[arg-type]
    if created_models:
        await flush_catalog(db)
        for model, item in created_models:  # type: ignore[misc]
            db.add(
                ModelEndpoint(
                    model_id=model.id,
                    provider_id=body.provider_id,
                    external_id=item.external_id,
                    weight=100,
                    priority=0,
                    enabled=model.status == 1,
                    remark="主节点",
                    version=1,
                    is_deleted=0,
                    status=1,
                )
            )
            audit(db, "model.imported", actor_id=actor_id, target_id=model.id)
        await commit_catalog(db)
        for model, _ in created_models:  # type: ignore[misc]
            await db.refresh(model)
    models_only = [m for m, _ in created_models]  # type: ignore[misc]
    serialized = await _serialize_models_batch(db, models_only)
    return ModelImportOut(created=serialized, skipped_existing=skipped_existing)


async def list_models(
    db: AsyncSession,
    *,
    is_admin: bool,
    usable: bool = False,
    provider_id: int | None = None,
    model_kind: ModelKind | None = None,
    status: int | None = None,
    page: int = 1,
    page_size: int = 20,
    default_max_output_tokens: int = 4096,
    required_max_output_tokens: int | None = None,
    requires_tools: bool = False,
) -> ModelPageOut:
    """统一模型目录查询：管理员可查全量目录，普通用户或 usable=true 返回可用视图及可选性评估。"""
    effective_usable = usable or not is_admin
    conditions = [ModelCatalog.is_deleted == 0]
    if model_kind is not None:
        conditions.append(ModelCatalog.model_kind == model_kind)
    elif effective_usable:
        conditions.append(ModelCatalog.model_kind == ModelKind.CHAT)
    if effective_usable:
        conditions.append(ModelCatalog.status == 1)
    elif status is not None:
        conditions.append(ModelCatalog.status == status)
    if provider_id is not None:
        ep_subq = select(ModelEndpoint.model_id).where(
            ModelEndpoint.provider_id == provider_id,
            ModelEndpoint.is_deleted == 0,
        )
        conditions.append(ModelCatalog.id.in_(ep_subq))

    if not effective_usable:
        total = await db.scalar(select(func.count()).select_from(ModelCatalog).where(*conditions))
        rows = list(
            (await db.scalars(select(ModelCatalog).where(*conditions).order_by(ModelCatalog.id).offset((page - 1) * page_size).limit(page_size))).all()
        )
        return ModelPageOut(
            items=await _serialize_models_batch(db, rows),
            total=int(total or 0),
            page=page,
            page_size=page_size,
        )

    # usable 视图：过滤具备启用物理节点且通过基础文本能力检查的模型，并附带 selectable/reason/notice
    all_rows = list((await db.scalars(select(ModelCatalog).where(*conditions).order_by(ModelCatalog.id))).all())
    primaries = await load_primary_endpoints_batch(db, [m.id for m in all_rows], require_enabled=True)
    chat_default_id = await db.scalar(
        select(ModelDefaultSlotBinding.model_id).where(ModelDefaultSlotBinding.slot == ModelDefaultSlot.CHAT.value)
    )
    cap_tokens = required_max_output_tokens if required_max_output_tokens is not None else default_max_output_tokens
    filtered: list[ModelCatalog] = []
    elig_map: dict[int, tuple[bool, Any, str | None]] = {}
    for model in all_rows:
        pair = primaries.get(model.id)
        if pair is None:
            continue
        _ep, prov = pair
        issue = check_model_eligibility(
            model,
            prov,
            max_output_tokens=cap_tokens,
            requires_tools=requires_tools,
        )
        if model.model_kind == ModelKind.CHAT and not (
            ModelCapability.TEXT in (model.verified_capabilities or [])
            or (model.availability_failure and ModelCapability.TEXT in (model.capabilities or []))
        ):
            continue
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

    if ("status" in fields and body.status == 0) or fields & {"model_kind", "capabilities", "context_window"}:
        linked = await db.scalar(select(AgentConfig.id).where(AgentConfig.default_model_id == model.id, AgentConfig.is_deleted == 0).limit(1))
        if linked is not None:
            raise CustomException(status_code=409, error_code="MODEL_IN_USE", detail="模型仍被 Agent 引用，请先更换其默认模型")

    for name in ("display_name", "model_kind", "model_family", "context_window", "max_output_tokens", "embedding_dimensions", "status"):
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in {"display_name", "model_kind", "model_family", "status"} and value is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="必填字段不能为空")
        setattr(model, name, value.strip() if name == "display_name" else value)

    if "dialect_config" in fields:
        model.dialect_config = dict(body.dialect_config or {})
    if "capabilities" in fields:
        if body.capabilities is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="模型能力不能为空")
        model.capabilities = list(dict.fromkeys(body.capabilities))
        model.verified_capabilities = []
        model.capabilities_verified = False
    if model.status == 0:
        await db.execute(delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.model_id == model.id))
    model.version += 1
    audit(db, "model.updated", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    return (await _serialize_models_batch(db, [model]))[0]


async def delete_model(db: AsyncSession, model_id: int, actor_id: int, *, expected_version: int) -> None:
    model = await get_model_or_404(db, model_id)
    if model.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="模型版本已变化，请刷新后重试")
    linked = await db.scalar(select(AgentConfig.id).where(AgentConfig.default_model_id == model.id, AgentConfig.is_deleted == 0).limit(1))
    if linked is not None:
        raise CustomException(status_code=409, error_code="MODEL_IN_USE", detail="模型仍被 Agent 引用，请先更换其默认模型")
    model.is_deleted = model.id
    model.status = 0
    model.version += 1
    await db.execute(delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.model_id == model.id))
    await db.execute(update(ModelEndpoint).where(ModelEndpoint.model_id == model.id).values(is_deleted=1, enabled=False))
    audit(db, "model.deleted", actor_id=actor_id, target_id=model.id)
    await db.commit()


async def get_model_defaults(db: AsyncSession) -> ModelDefaultsOut:
    rows = (await db.execute(select(ModelDefaultSlotBinding.slot, ModelDefaultSlotBinding.model_id))).all()
    mapping = {slot: model_id for slot, model_id in rows}
    return ModelDefaultsOut(
        chat_default=mapping.get(ModelDefaultSlot.CHAT.value),
        summary_default=mapping.get(ModelDefaultSlot.SUMMARY.value),
        embedding_default=mapping.get(ModelDefaultSlot.EMBEDDING.value),
        rerank_default=mapping.get(ModelDefaultSlot.RERANK.value),
        ocr_default=mapping.get(ModelDefaultSlot.OCR.value),
    )


async def update_model_defaults(db: AsyncSession, actor_id: int, body: ModelDefaultsUpdateIn) -> ModelDefaultsOut:
    fields = body.model_fields_set
    now = shanghai_now(naive=True)
    for slot in ModelDefaultSlot:
        if slot.value not in fields:
            continue
        target_model_id = getattr(body, slot.value)
        if target_model_id is None:
            await db.execute(delete(ModelDefaultSlotBinding).where(ModelDefaultSlotBinding.slot == slot.value))
            audit(db, "model.default_cleared", actor_id=actor_id, subject=slot.value)
            continue
        model = await get_model_or_404(db, target_model_id)
        primary = await resolve_primary_endpoint_and_provider(db, model.id, require_enabled=True)
        if model.status != 1 or primary is None:
            raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或无可用物理节点的模型不能设为默认")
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
        existing = await db.get(ModelDefaultSlotBinding, slot.value)
        if existing is None:
            db.add(ModelDefaultSlotBinding(slot=slot.value, model_id=model.id, updated_by=actor_id, updated_at=now))
        else:
            existing.model_id = model.id
            existing.updated_by = actor_id
            existing.updated_at = now
        audit(db, "model.default_changed", actor_id=actor_id, target_id=model.id, subject=slot.value)
    await commit_catalog(db)
    return await get_model_defaults(db)


async def list_model_endpoints(db: AsyncSession, model_id: int) -> list[ModelEndpointOut]:
    await get_model_or_404(db, model_id)
    rows = (
        await db.scalars(
            select(ModelEndpoint)
            .where(ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
            .order_by(ModelEndpoint.priority.asc(), ModelEndpoint.weight.desc(), ModelEndpoint.id.asc())
        )
    ).all()
    return [ModelEndpointOut.model_validate(row) for row in rows]


async def add_model_endpoint(db: AsyncSession, model_id: int, actor_id: int, body: ModelEndpointIn) -> ModelEndpointOut:
    await get_model_or_404(db, model_id)
    await get_provider_or_404(db, body.provider_id)
    endpoint = ModelEndpoint(
        model_id=model_id,
        provider_id=body.provider_id,
        external_id=body.external_id.strip(),
        weight=body.weight,
        priority=body.priority,
        max_concurrency=body.max_concurrency,
        enabled=body.enabled,
        remark=body.remark,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(endpoint)
    await flush_catalog(db)
    audit(db, "model.endpoint_added", actor_id=actor_id, target_id=endpoint.id, subject=str(model_id))
    await commit_catalog(db)
    await db.refresh(endpoint)
    return ModelEndpointOut.model_validate(endpoint)


async def update_model_endpoint(
    db: AsyncSession,
    model_id: int,
    endpoint_id: int,
    actor_id: int,
    body: ModelEndpointUpdateIn,
    *,
    expected_version: int,
) -> ModelEndpointOut:
    await get_model_or_404(db, model_id)
    endpoint = await db.scalar(
        select(ModelEndpoint).where(ModelEndpoint.id == endpoint_id, ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
    )
    if endpoint is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="副本节点不存在")
    if endpoint.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="副本节点版本已变化，请刷新后重试")
    fields = body.model_fields_set
    for name in ("external_id", "weight", "priority", "max_concurrency", "enabled", "remark"):
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in {"external_id", "weight", "priority", "enabled"} and value is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="必填字段不能为空")
        setattr(endpoint, name, value.strip() if name == "external_id" else value)
    endpoint.version += 1
    audit(db, "model.endpoint_updated", actor_id=actor_id, target_id=endpoint.id, subject=str(model_id))
    await commit_catalog(db)
    await db.refresh(endpoint)
    return ModelEndpointOut.model_validate(endpoint)


async def delete_model_endpoint(
    db: AsyncSession,
    model_id: int,
    endpoint_id: int,
    actor_id: int,
    *,
    expected_version: int,
) -> None:
    await get_model_or_404(db, model_id)
    endpoint = await db.scalar(
        select(ModelEndpoint).where(ModelEndpoint.id == endpoint_id, ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
    )
    if endpoint is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="副本节点不存在")
    if endpoint.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="副本节点版本已变化，请刷新后重试")
    active_count = await db.scalar(
        select(func.count()).select_from(ModelEndpoint).where(ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
    )
    if (active_count or 0) <= 1:
        raise CustomException(status_code=409, error_code="LAST_ENDPOINT_PROTECTED", detail="逻辑模型至少需保留一个物理推理节点")
    endpoint.is_deleted = endpoint.id
    endpoint.enabled = False
    endpoint.version += 1
    audit(db, "model.endpoint_deleted", actor_id=actor_id, target_id=endpoint.id, subject=str(model_id))
    await db.commit()


def _record_probe_call(
    db: AsyncSession,
    *,
    actor_id: int,
    provider_id: int,
    model: ModelCatalog,
    call_type: str,
    result: ModelTestOut,
) -> ModelCallRecord:
    record = ModelCallRecord(
        actor_id=actor_id,
        provider_id=provider_id,
        model_id=model.id,
        endpoint_id=result.endpoint_id if (result.endpoint_id and result.endpoint_id > 0) else None,
        external_id=result.external_id,
        call_type=call_type,
        available=result.available,
        latency_ms=result.latency_ms,
        ttft_ms=result.ttft_ms,
        upstream_status_code=result.upstream_status_code,
        failure=result.failure,
        input_tokens=result.input_tokens,
        output_tokens=result.output_tokens,
        cached_input_tokens=result.cached_input_tokens,
        reasoning_tokens=result.reasoning_tokens,
    )
    db.add(record)
    return record


async def run_model_probes(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    capabilities: Sequence[ProbeCapability] | None = None,
) -> ModelProbeOut:
    """统一模型连通性与能力探测入口（支持单项、多项与默认全量探测）。"""
    model = await get_model_or_404(db, model_id)
    primary = await resolve_primary_endpoint_and_provider(db, model.id, require_enabled=True)
    if model.status != 1 or primary is None:
        raise CustomException(status_code=409, error_code="MODEL_UNAVAILABLE", detail="停用或无可用物理节点的模型不能探测")
    _ep, provider = primary
    target_caps = list(capabilities) if capabilities else list(model.capabilities or [])
    if not target_caps:
        default_by_kind: dict[str, list[ProbeCapability]] = {
            ModelKind.CHAT: [ModelCapability.TEXT, ModelCapability.STREAMING, ModelCapability.TOOLS],
            ModelKind.EMBEDDING: [ModelCapability.EMBEDDING],
            ModelKind.RERANK: [ModelCapability.RERANK],
            ModelKind.OCR: [ModelCapability.OCR],
        }
        target_caps = default_by_kind.get(model.model_kind, [ModelCapability.TEXT])

    endpoints = await load_model_endpoints(db, model)
    snapshot = (model.id, model.version)
    pairs = await probe_capabilities_batch(model, provider, target_caps, endpoints=endpoints)

    verified = set(model.verified_capabilities or [])
    declared = list(model.capabilities or [])
    outputs: list[CapabilityTestOut] = []
    any_available = False
    for cap, res in pairs:
        rec = _record_probe_call(db, actor_id=actor_id, provider_id=provider.id, model=model, call_type=f"{cap}_probe", result=res)
        await db.flush()
        res.record_id = rec.id
        if res.available:
            any_available = True
            verified.add(cap)
            if cap not in declared:
                declared.append(cap)
            if res.embedding_dimensions and model.embedding_dimensions is None:
                model.embedding_dimensions = res.embedding_dimensions
        elif res.failure != ModelProbeFailure.OUTPUT_LIMIT:
            verified.discard(cap)
        outputs.append(CapabilityTestOut(capability=cap, result=res, verified_capabilities=sorted(verified)))

    if any_available:
        await record_model_availability(db, model, failure=None, available=True, snapshot=snapshot)
    elif pairs:
        first_res = pairs[0][1]
        await record_model_availability(
            db,
            model,
            failure=first_res.failure,
            available=False,
            upstream_status_code=first_res.upstream_status_code,
            snapshot=snapshot,
        )

    model.capabilities = declared
    model.verified_capabilities = sorted(verified)
    model.capabilities_verified = bool(declared) and set(declared).issubset(verified)
    audit(db, "model.probed", actor_id=actor_id, target_id=model.id)
    await db.commit()
    return ModelProbeOut(results=outputs, verified_capabilities=model.verified_capabilities or [])


async def list_model_gateway_calls(db: AsyncSession, model_id: int, page: int, page_size: int) -> ModelGatewayCallPageOut:
    model = await db.get(ModelCatalog, model_id)
    if model is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="模型不存在")
    condition = ModelCallRecord.model_id == model_id
    total = await db.scalar(select(func.count()).select_from(ModelCallRecord).where(condition))
    records = (
        await db.scalars(
            select(ModelCallRecord).where(condition).order_by(ModelCallRecord.id.desc()).offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    return ModelGatewayCallPageOut(
        items=[ModelCallOut.model_validate(record) for record in records],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )
