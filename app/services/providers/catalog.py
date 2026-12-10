# -*- coding: utf-8 -*-
"""内网供应商连接、逻辑模型、物理节点副本池与探测的完整领域服务（薄路由唯一入口）。"""

from collections.abc import Sequence
from typing import Any

from pydantic import SecretStr
from sqlalchemy import func, select, update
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
from app.models.provider import ModelCatalog, ModelEndpoint, ProviderConnection
from app.models.run import ModelCallRecord
from app.schemas.provider import (
    AgentModelOptionOut,
    CapabilityBatchTestOut,
    CapabilityTestOut,
    ConnectionTestOut,
    DiscoveredModelOut,
    ModelCallOut,
    ModelCallPageOut,
    ModelCreateIn,
    ModelDiscoveryOut,
    ModelEndpointIn,
    ModelEndpointOut,
    ModelEndpointUpdateIn,
    ModelImportIn,
    ModelImportOut,
    ModelOut,
    ModelTestOut,
    ModelUpdateIn,
    ProbeCapability,
    ProviderCreateIn,
    ProviderKindOut,
    ProviderOut,
    ProviderUpdateIn,
)
from app.services.auth.identity import audit
from app.services.providers.availability import model_availability_notice, record_model_availability
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import infer_model_metadata, validate_base_url, validate_headers
from app.services.providers.gateway import load_model_endpoints
from app.services.providers.probe import probe_capabilities_batch, probe_capability, probe_model, probe_provider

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


def list_provider_kinds() -> list[dict]:
    return [item.model_dump(mode="json") for item in PROVIDER_KINDS]


async def get_provider_or_404(db: AsyncSession, provider_id: int) -> ProviderConnection:
    provider = await db.get(ProviderConnection, provider_id)
    if provider is None or provider.is_deleted != 0:
        raise CustomException(status_code=404, custom_code=10002, detail="供应商连接不存在")
    return provider


async def get_model_or_404(db: AsyncSession, model_id: int) -> ModelCatalog:
    model = await db.get(ModelCatalog, model_id)
    if model is None or model.is_deleted != 0:
        raise CustomException(status_code=404, custom_code=10002, detail="模型不存在")
    return model


async def commit_catalog(db: AsyncSession) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10003, detail="连接名称、模型 ID 或节点绑定已存在") from None


async def flush_catalog(db: AsyncSession) -> None:
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, custom_code=10003, detail="连接名称、模型 ID 或节点绑定已存在") from None


def _apply_provider_credentials(provider: ProviderConnection, body: ProviderCreateIn | ProviderUpdateIn) -> bool:
    """只替换请求中明确传入的凭据字段；返回凭据密文是否发生变化。"""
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
            raise CustomException(status_code=400, custom_code=10006, detail="static_headers 须为字符串键值对象")
        validate_headers(static_headers)
    passthrough = cleaned.get("passthrough_headers")
    if passthrough is not None:
        allowed_sources = {"user_id", "username", "session_id", "thread_id", "run_id", "trace_id"}
        if not isinstance(passthrough, dict) or any(
            not isinstance(k, str) or v not in allowed_sources for k, v in passthrough.items()
        ):
            raise CustomException(status_code=400, custom_code=10006, detail="passthrough_headers 仅支持映射到受控上下文字段")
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


async def create_provider(db: AsyncSession, actor_id: int, body: ProviderCreateIn) -> dict:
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
        is_deleted=0,
        creator_id=actor_id,
    )
    _apply_provider_credentials(provider, body)
    db.add(provider)
    await flush_catalog(db)
    audit(db, "provider.created", actor_id=actor_id, target_id=provider.id)
    await commit_catalog(db)
    await db.refresh(provider)
    return ProviderOut.model_validate(provider).model_dump(mode="json")


async def list_providers(db: AsyncSession) -> list[dict]:
    rows = (await db.scalars(select(ProviderConnection).where(ProviderConnection.is_deleted == 0).order_by(ProviderConnection.id))).all()
    return [ProviderOut.model_validate(row).model_dump(mode="json") for row in rows]


async def get_provider_detail(db: AsyncSession, provider_id: int) -> dict:
    provider = await get_provider_or_404(db, provider_id)
    return ProviderOut.model_validate(provider).model_dump(mode="json")


async def update_provider(db: AsyncSession, provider_id: int, actor_id: int, body: ProviderUpdateIn) -> dict:
    """更新内网连接；凭据、请求头、超时、并发上限支持零停机在线热轮换，不因 Agent 引用而阻断。"""
    provider = await get_provider_or_404(db, provider_id)
    fields = body.model_fields_set
    previous_base_url = provider.base_url
    previous_kind = provider.kind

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
        if name in required_fields and value is None:
            raise CustomException(status_code=400, custom_code=10005, detail="必填字段不能为空")
        if name == "name":
            value = value.strip()
            provider.name_key = value.lower()
        elif name == "ca_bundle_path" and isinstance(value, str):
            value = value.strip() or None
        setattr(provider, name, value)

    if "base_url" in fields:
        if body.base_url is None:
            raise CustomException(status_code=400, custom_code=10005, detail="接口地址不能为空")
        provider.base_url = validate_base_url(body.base_url)
    if "auth_config" in fields:
        if body.auth_config is None:
            raise CustomException(status_code=400, custom_code=10005, detail="认证配置不能为 null")
        provider.auth_config = _validate_auth_config(body.auth_config)

    creds_changed = _apply_provider_credentials(provider, body)
    endpoint_identity_changed = previous_base_url != provider.base_url or previous_kind != provider.kind

    # 仅在停用通道时检查是否仍有活跃 Agent 强引用该通道主模型；凭据/头/超时/并发支持在线热更新
    if "status" in fields and body.status == 0:
        linked = await db.scalar(
            select(AgentConfig.id)
            .join(ModelCatalog, AgentConfig.default_model_id == ModelCatalog.id)
            .where(ModelCatalog.provider_id == provider.id, AgentConfig.is_deleted == 0)
            .limit(1)
        )
        if linked is not None:
            raise CustomException(status_code=409, custom_code=10005, detail="通道仍被 Agent 引用，请先更换其默认模型再停用")

    await flush_catalog(db)
    if endpoint_identity_changed:
        await db.execute(
            update(ModelCatalog)
            .where(ModelCatalog.provider_id == provider.id)
            .values(verified_capabilities=[], capabilities_verified=False, availability_failure=None, availability_checked_at=None)
        )
    elif creds_changed:
        # 密钥热轮换后清除历史认证阻断，保留已验证能力标签
        await db.execute(
            update(ModelCatalog)
            .where(ModelCatalog.provider_id == provider.id, ModelCatalog.availability_failure.in_(("model_authentication", "model_access_denied")))
            .values(availability_failure=None, availability_checked_at=None)
        )
    if provider.status == 0:
        await db.execute(update(ModelCatalog).where(ModelCatalog.provider_id == provider.id).values(is_default=False, default_slot=None))
    audit(db, "provider.updated", actor_id=actor_id, target_id=provider.id)
    await commit_catalog(db)
    await db.refresh(provider)
    get_provider_client_pool().invalidate(provider.id)
    return ProviderOut.model_validate(provider).model_dump(mode="json")


async def delete_provider(db: AsyncSession, provider_id: int, actor_id: int) -> None:
    provider = await get_provider_or_404(db, provider_id)
    linked_model = await db.scalar(select(ModelCatalog.id).where(ModelCatalog.provider_id == provider.id, ModelCatalog.is_deleted == 0).limit(1))
    linked_ep = await db.scalar(select(ModelEndpoint.id).where(ModelEndpoint.provider_id == provider.id, ModelEndpoint.is_deleted == 0).limit(1))
    if linked_model is not None or linked_ep is not None:
        raise CustomException(status_code=409, custom_code=10005, detail="该连接仍关联模型或副本节点，不能删除")
    provider.is_deleted = 1
    provider.status = 0
    audit(db, "provider.deleted", actor_id=actor_id, target_id=provider.id)
    await db.commit()
    get_provider_client_pool().invalidate(provider.id)


async def test_provider_connection(db: AsyncSession, provider_id: int, actor_id: int) -> dict:
    provider = await get_provider_or_404(db, provider_id)
    result: ConnectionTestOut = await probe_provider(provider)
    audit(db, "provider.tested", actor_id=actor_id, target_id=provider.id)
    await db.commit()
    return result.model_dump()


async def discover_provider_models(db: AsyncSession, provider_id: int) -> dict:
    provider = await get_provider_or_404(db, provider_id)
    probe = await probe_provider(provider)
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
    ).model_dump(mode="json")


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


def _serialize_model(model: ModelCatalog, endpoint_count: int = 1) -> dict:
    data = ModelOut.model_validate(model).model_dump(mode="json")
    data["endpoint_count"] = max(1, endpoint_count)
    return data


async def create_model(db: AsyncSession, actor_id: int, body: ModelCreateIn) -> dict:
    await get_provider_or_404(db, body.provider_id)
    model = ModelCatalog(
        provider_id=body.provider_id,
        external_id=body.external_id.strip(),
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
        is_default=False,
        status=body.status,
        is_deleted=0,
        creator_id=actor_id,
    )
    db.add(model)
    await flush_catalog(db)
    db.add(
        ModelEndpoint(
            model_id=model.id,
            provider_id=model.provider_id,
            external_id=model.external_id,
            weight=100,
            priority=0,
            enabled=model.status == 1,
            remark="主节点",
            is_deleted=0,
            status=1,
        )
    )
    audit(db, "model.created", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    return _serialize_model(model, endpoint_count=1)


async def import_models(db: AsyncSession, actor_id: int, body: ModelImportIn) -> tuple[dict, int]:
    await get_provider_or_404(db, body.provider_id)
    external_ids = [item.external_id for item in body.models]
    if len(external_ids) != len(set(external_ids)):
        raise CustomException(status_code=400, custom_code=10005, detail="请求中包含重复模型 ID")
    existing = (
        await db.scalars(
            select(ModelCatalog).where(ModelCatalog.provider_id == body.provider_id, ModelCatalog.external_id.in_(external_ids))
        )
    ).all()
    existing_by_id = {model.external_id: model for model in existing}
    created: list[ModelCatalog] = []
    skipped_existing: list[str] = []
    for item in body.models:
        model = existing_by_id.get(item.external_id)
        if model is not None and model.is_deleted == 0:
            skipped_existing.append(item.external_id)
            continue
        if model is None:
            model = ModelCatalog(provider_id=body.provider_id, external_id=item.external_id, creator_id=actor_id)
            db.add(model)
        model.display_name = item.display_name or item.external_id[:128]
        model.model_kind = item.model_kind
        model.model_family = item.model_family
        model.capabilities = list(dict.fromkeys(item.capabilities))
        model.verified_capabilities = []
        model.capabilities_verified = False
        model.availability_failure = None
        model.availability_checked_at = None
        model.context_window = item.context_window
        model.max_output_tokens = item.max_output_tokens
        model.embedding_dimensions = item.embedding_dimensions
        model.dialect_config = {}
        model.status = item.status
        model.is_default = False
        model.default_slot = None
        model.is_deleted = 0
        created.append(model)
    if created:
        await flush_catalog(db)
        existing_eps = set(
            (
                await db.execute(
                    select(ModelEndpoint.model_id, ModelEndpoint.provider_id, ModelEndpoint.external_id).where(
                        ModelEndpoint.model_id.in_([m.id for m in created]),
                        ModelEndpoint.is_deleted == 0,
                    )
                )
            ).all()
        )
        for model in created:
            key = (model.id, model.provider_id, model.external_id)
            if key not in existing_eps:
                db.add(
                    ModelEndpoint(
                        model_id=model.id,
                        provider_id=model.provider_id,
                        external_id=model.external_id,
                        weight=100,
                        priority=0,
                        enabled=model.status == 1,
                        remark="主节点",
                        is_deleted=0,
                        status=1,
                    )
                )
            audit(db, "model.imported", actor_id=actor_id, target_id=model.id)
        await commit_catalog(db)
        for model in created:
            await db.refresh(model)
    result = ModelImportOut(created=[ModelOut.model_validate(model) for model in created], skipped_existing=skipped_existing)
    return result.model_dump(mode="json"), (201 if created else 200)


async def list_models(db: AsyncSession, *, provider_id: int | None = None, model_kind: ModelKind | None = None) -> list[dict]:
    query = select(ModelCatalog).where(ModelCatalog.is_deleted == 0)
    if provider_id is not None:
        query = query.where(ModelCatalog.provider_id == provider_id)
    if model_kind is not None:
        query = query.where(ModelCatalog.model_kind == model_kind)
    models = list((await db.scalars(query.order_by(ModelCatalog.id))).all())
    counts = await _endpoint_counts(db, [m.id for m in models])
    return [_serialize_model(m, counts.get(m.id, 1)) for m in models]


async def list_available_models(db: AsyncSession, *, default_max_output_tokens: int) -> list[dict]:
    """基于单一真相源返回可用于创建 Agent 对话的已验证文本模型。"""
    minimum_context_window = default_max_output_tokens + CONTEXT_OVERHEAD_TOKENS + MIN_CONTEXT_INPUT_TOKENS
    rows = await db.execute(
        select(ModelCatalog, ProviderConnection)
        .join(ProviderConnection, ModelCatalog.provider_id == ProviderConnection.id)
        .where(
            ModelCatalog.is_deleted == 0,
            ModelCatalog.status == 1,
            ModelCatalog.model_kind == ModelKind.CHAT,
            ProviderConnection.is_deleted == 0,
            ProviderConnection.status == 1,
        )
        .order_by(ModelCatalog.is_default.desc(), ModelCatalog.id)
    )
    return [
        AgentModelOptionOut(
            id=model.id,
            display_name=model.display_name,
            model_kind=ModelKind(model.model_kind),
            model_family=model.model_family,
            context_window=model.context_window,
            selectable=not bool(model.availability_failure),
            notice=model_availability_notice(model),
        ).model_dump(mode="json")
        for model, _provider in rows
        if (ModelCapability.TEXT in (model.verified_capabilities or []) or (model.availability_failure and ModelCapability.TEXT in (model.capabilities or [])))
        and (model.context_window is None or model.context_window >= minimum_context_window)
    ]


async def get_model_detail(db: AsyncSession, model_id: int) -> dict:
    model = await get_model_or_404(db, model_id)
    counts = await _endpoint_counts(db, [model.id])
    return _serialize_model(model, counts.get(model.id, 1))


async def update_model(db: AsyncSession, model_id: int, actor_id: int, body: ModelUpdateIn) -> dict:
    await db.scalar(select(ModelCatalog.id).where(ModelCatalog.id == model_id).with_for_update())
    model = await get_model_or_404(db, model_id)
    fields = body.model_fields_set
    previous_external_id = model.external_id

    if ("status" in fields and body.status == 0) or fields & {"external_id", "model_kind", "capabilities", "context_window"}:
        linked = await db.scalar(select(AgentConfig.id).where(AgentConfig.default_model_id == model.id, AgentConfig.is_deleted == 0).limit(1))
        if linked is not None:
            raise CustomException(status_code=409, custom_code=10005, detail="模型仍被 Agent 引用，请先更换其默认模型")

    for name in ("external_id", "display_name", "model_kind", "model_family", "context_window", "max_output_tokens", "embedding_dimensions", "status"):
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in {"external_id", "display_name", "model_kind", "model_family", "status"} and value is None:
            raise CustomException(status_code=400, custom_code=10005, detail="必填字段不能为空")
        setattr(model, name, value.strip() if name in {"external_id", "display_name"} else value)

    if "dialect_config" in fields:
        model.dialect_config = dict(body.dialect_config or {})
    if "capabilities" in fields:
        if body.capabilities is None:
            raise CustomException(status_code=400, custom_code=10005, detail="模型能力不能为空")
        model.capabilities = list(dict.fromkeys(body.capabilities))
        model.verified_capabilities = []
        model.capabilities_verified = False
    if "external_id" in fields and model.external_id != previous_external_id:
        model.availability_failure = None
        model.availability_checked_at = None
        model.verified_capabilities = []
        model.capabilities_verified = False
        await db.execute(
            update(ModelEndpoint)
            .where(
                ModelEndpoint.model_id == model.id,
                ModelEndpoint.provider_id == model.provider_id,
                ModelEndpoint.external_id == previous_external_id,
                ModelEndpoint.is_deleted == 0,
            )
            .values(external_id=model.external_id)
        )
    if model.status == 0:
        model.is_default = False
        model.default_slot = None
    audit(db, "model.updated", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    counts = await _endpoint_counts(db, [model.id])
    return _serialize_model(model, counts.get(model.id, 1))


async def delete_model(db: AsyncSession, model_id: int, actor_id: int) -> None:
    await db.scalar(select(ModelCatalog.id).where(ModelCatalog.id == model_id).with_for_update())
    model = await get_model_or_404(db, model_id)
    linked = await db.scalar(select(AgentConfig.id).where(AgentConfig.default_model_id == model.id, AgentConfig.is_deleted == 0).limit(1))
    if linked is not None:
        raise CustomException(status_code=409, custom_code=10005, detail="模型仍被 Agent 引用，请先更换其默认模型")
    model.is_deleted = 1
    model.status = 0
    model.is_default = False
    model.default_slot = None
    await db.execute(update(ModelEndpoint).where(ModelEndpoint.model_id == model.id).values(is_deleted=1, enabled=False))
    audit(db, "model.deleted", actor_id=actor_id, target_id=model.id)
    await db.commit()


async def set_default_model(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    *,
    slot: ModelDefaultSlot = ModelDefaultSlot.CHAT,
) -> dict:
    model = await get_model_or_404(db, model_id)
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="停用的模型或通道不能设为默认")
    expected_kind = _SLOT_ALLOWED_KINDS[slot]
    if ModelKind(model.model_kind) != expected_kind:
        raise CustomException(status_code=409, custom_code=10005, detail=f"默认槽位 {slot.value} 仅允许绑定 {expected_kind.value} 类型模型")
    notice = model_availability_notice(model)
    if notice:
        raise CustomException(status_code=409, custom_code=10005, detail=notice)
    clear_values: dict[str, Any] = {"default_slot": None}
    if slot == ModelDefaultSlot.CHAT:
        clear_values["is_default"] = False
    await db.execute(update(ModelCatalog).where(ModelCatalog.default_slot == slot.value).values(**clear_values))
    if slot == ModelDefaultSlot.CHAT:
        await db.execute(update(ModelCatalog).where(ModelCatalog.is_default.is_(True)).values(is_default=False))
        model.is_default = True
    model.default_slot = slot.value
    audit(db, "model.default_changed", actor_id=actor_id, target_id=model.id)
    await commit_catalog(db)
    await db.refresh(model)
    counts = await _endpoint_counts(db, [model.id])
    return _serialize_model(model, counts.get(model.id, 1))


async def list_model_endpoints(db: AsyncSession, model_id: int) -> list[dict]:
    await get_model_or_404(db, model_id)
    rows = (
        await db.scalars(
            select(ModelEndpoint)
            .where(ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
            .order_by(ModelEndpoint.priority.asc(), ModelEndpoint.id.asc())
        )
    ).all()
    return [ModelEndpointOut.model_validate(row).model_dump(mode="json") for row in rows]


async def add_model_endpoint(db: AsyncSession, model_id: int, actor_id: int, body: ModelEndpointIn) -> dict:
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
        is_deleted=0,
        status=1,
    )
    db.add(endpoint)
    await flush_catalog(db)
    audit(db, "model.endpoint_added", actor_id=actor_id, target_id=endpoint.id, subject=str(model_id))
    await commit_catalog(db)
    await db.refresh(endpoint)
    return ModelEndpointOut.model_validate(endpoint).model_dump(mode="json")


async def update_model_endpoint(db: AsyncSession, model_id: int, endpoint_id: int, actor_id: int, body: ModelEndpointUpdateIn) -> dict:
    await get_model_or_404(db, model_id)
    endpoint = await db.scalar(
        select(ModelEndpoint).where(ModelEndpoint.id == endpoint_id, ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
    )
    if endpoint is None:
        raise CustomException(status_code=404, custom_code=10002, detail="副本节点不存在")
    fields = body.model_fields_set
    for name in ("external_id", "weight", "priority", "max_concurrency", "enabled", "remark"):
        if name not in fields:
            continue
        value = getattr(body, name)
        if name in {"external_id", "weight", "priority", "enabled"} and value is None:
            raise CustomException(status_code=400, custom_code=10005, detail="必填字段不能为空")
        setattr(endpoint, name, value.strip() if name == "external_id" else value)
    audit(db, "model.endpoint_updated", actor_id=actor_id, target_id=endpoint.id, subject=str(model_id))
    await commit_catalog(db)
    await db.refresh(endpoint)
    return ModelEndpointOut.model_validate(endpoint).model_dump(mode="json")


async def delete_model_endpoint(db: AsyncSession, model_id: int, endpoint_id: int, actor_id: int) -> None:
    await get_model_or_404(db, model_id)
    endpoint = await db.scalar(
        select(ModelEndpoint).where(ModelEndpoint.id == endpoint_id, ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
    )
    if endpoint is None:
        raise CustomException(status_code=404, custom_code=10002, detail="副本节点不存在")
    active_count = await db.scalar(
        select(func.count()).select_from(ModelEndpoint).where(ModelEndpoint.model_id == model_id, ModelEndpoint.is_deleted == 0)
    )
    if (active_count or 0) <= 1:
        raise CustomException(status_code=409, custom_code=10005, detail="逻辑模型至少需保留一个物理推理节点")
    endpoint.is_deleted = 1
    endpoint.enabled = False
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
        external_id=model.external_id,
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


async def test_model_connectivity(db: AsyncSession, model_id: int, actor_id: int) -> dict:
    model = await get_model_or_404(db, model_id)
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="停用的模型或连接不能测试")
    snapshot = (model.id, model.provider_id, model.external_id, model.update_time)
    endpoints = await load_model_endpoints(db, model, provider)
    result = await probe_model(model, provider, endpoints=endpoints)
    await record_model_availability(
        db,
        model,
        failure=result.failure,
        available=result.available,
        upstream_status_code=result.upstream_status_code,
        snapshot=snapshot,
    )
    if result.available and result.embedding_dimensions and model.embedding_dimensions is None:
        model.embedding_dimensions = result.embedding_dimensions
    record = _record_probe_call(
        db,
        actor_id=actor_id,
        provider_id=provider.id,
        model=model,
        call_type=f"{model.model_kind}_probe",
        result=result,
    )
    await db.flush()
    result.record_id = record.id
    audit(db, "model.tested", actor_id=actor_id, target_id=model.id)
    await db.commit()
    return result.model_dump(mode="json")


async def test_model_capability(db: AsyncSession, model_id: int, actor_id: int, capability: ProbeCapability) -> dict:
    model = await get_model_or_404(db, model_id)
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="停用的模型或连接不能测试")
    external_id = model.external_id
    provider_fingerprint = (provider.base_url, provider.kind)
    snapshot = (model.id, model.provider_id, model.external_id, model.update_time)
    endpoints = await load_model_endpoints(db, model, provider)
    result = await probe_capability(model, provider, capability, endpoints=endpoints)
    await record_model_availability(
        db,
        model,
        failure=result.failure,
        available=result.available,
        upstream_status_code=result.upstream_status_code,
        snapshot=snapshot,
    )
    record = _record_probe_call(
        db,
        actor_id=actor_id,
        provider_id=provider.id,
        model=model,
        call_type=f"{capability}_probe",
        result=result,
    )
    await db.flush()
    result.record_id = record.id
    await db.refresh(model)
    await db.refresh(provider)
    if (
        model.status == 1
        and provider.status == 1
        and model.is_deleted == 0
        and provider.is_deleted == 0
        and model.external_id == external_id
        and (provider.base_url, provider.kind) == provider_fingerprint
    ):
        verified = set(model.verified_capabilities or [])
        if result.available:
            verified.add(capability)
            model.capabilities = list(dict.fromkeys([*(model.capabilities or []), capability]))
            if result.embedding_dimensions and model.embedding_dimensions is None:
                model.embedding_dimensions = result.embedding_dimensions
        elif result.failure != ModelProbeFailure.OUTPUT_LIMIT:
            verified.discard(capability)
        model.verified_capabilities = sorted(verified)
        model.capabilities_verified = bool(model.capabilities) and set(model.capabilities).issubset(verified)
    audit(db, "model.capability_tested", actor_id=actor_id, target_id=model.id)
    await db.commit()
    return CapabilityTestOut(capability=capability, result=result, verified_capabilities=model.verified_capabilities or []).model_dump(mode="json")


async def test_model_capabilities_batch(
    db: AsyncSession,
    model_id: int,
    actor_id: int,
    capabilities: Sequence[ProbeCapability] | None = None,
) -> dict:
    model = await get_model_or_404(db, model_id)
    provider = await get_provider_or_404(db, model.provider_id)
    if model.status != 1 or provider.status != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="停用的模型或连接不能测试")
    target_caps = list(capabilities) if capabilities else list(model.capabilities or [])
    if not target_caps:
        default_by_kind: dict[str, list[ProbeCapability]] = {
            ModelKind.CHAT: [ModelCapability.TEXT, ModelCapability.STREAMING, ModelCapability.TOOLS],
            ModelKind.EMBEDDING: [ModelCapability.EMBEDDING],
            ModelKind.RERANK: [ModelCapability.RERANK],
            ModelKind.OCR: [ModelCapability.OCR],
        }
        target_caps = default_by_kind.get(model.model_kind, [ModelCapability.TEXT])

    endpoints = await load_model_endpoints(db, model, provider)
    snapshot = (model.id, model.provider_id, model.external_id, model.update_time)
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
            db, model, failure=first_res.failure, available=False, upstream_status_code=first_res.upstream_status_code, snapshot=snapshot
        )

    model.capabilities = declared
    model.verified_capabilities = sorted(verified)
    model.capabilities_verified = bool(declared) and set(declared).issubset(verified)
    audit(db, "model.capability_batch_tested", actor_id=actor_id, target_id=model.id)
    await db.commit()
    return CapabilityBatchTestOut(results=outputs, verified_capabilities=model.verified_capabilities or []).model_dump(mode="json")


async def list_model_calls(db: AsyncSession, model_id: int, page: int, size: int) -> dict:
    model = await db.get(ModelCatalog, model_id)
    if model is None:
        raise CustomException(status_code=404, custom_code=10002, detail="模型不存在")
    condition = ModelCallRecord.model_id == model_id
    total = await db.scalar(select(func.count()).select_from(ModelCallRecord).where(condition))
    records = (
        await db.scalars(
            select(ModelCallRecord).where(condition).order_by(ModelCallRecord.id.desc()).offset((page - 1) * size).limit(size)
        )
    ).all()
    return ModelCallPageOut(
        records=[ModelCallOut.model_validate(record) for record in records],
        page=page,
        size=size,
        total=total or 0,
    ).model_dump(mode="json")
