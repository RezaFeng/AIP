# -*- coding: utf-8 -*-
"""模块 1 测试：Pydantic AI 原生 ModelProfile 解析、差量 capability_overrides 与 _build_target_profile。"""

from unittest.mock import patch

from pydantic_ai._json_schema import InlineDefsJsonSchemaTransformer
from pydantic_ai.profiles import ModelProfile

from app.core.enums.model import ModelCapability, ModelKind, ProviderKind
from app.models.provider import ModelCatalog
from app.services.providers.availability import effective_capabilities, native_capabilities
from app.services.providers.dialects import (
    native_capabilities_from_profile,
    resolve_dialect,
    resolve_native_model_profile,
)
from app.services.providers.gateway import ModelTarget, _build_target_profile


def test_resolve_native_model_profile_covers_standard_vllm_and_openai_families() -> None:
    # 1) standard_model 优先：vendor:model_id -> vendor/model_id
    p_gpt5 = resolve_native_model_profile("internal/custom-alias", standard_model="openai:gpt-5")
    assert p_gpt5.get("supports_thinking") is True
    assert p_gpt5.get("openai_supports_reasoning") is True
    assert ModelCapability.REASONING.value in native_capabilities_from_profile(p_gpt5)

    p_gpt4o = resolve_native_model_profile("internal/custom-alias", standard_model="openai:gpt-4o")
    assert p_gpt4o.get("supports_thinking") is False
    assert ModelCapability.REASONING.value not in native_capabilities_from_profile(p_gpt4o)
    assert {"text", "streaming", "tools", "vision", "structured_output"} == set(native_capabilities_from_profile(p_gpt4o))

    p_ds_reasoner = resolve_native_model_profile("my-ds", standard_model="deepseek:deepseek-reasoner")
    assert p_ds_reasoner.get("supports_thinking") is True
    assert ModelCapability.REASONING.value in native_capabilities_from_profile(p_ds_reasoner)

    # 2) external_id 裸名经 VLLMProvider.model_profile 覆盖 qwen/deepseek/glm/llama/mistral/gpt-oss
    p_qwen3 = resolve_native_model_profile("Qwen3-32B")
    assert p_qwen3.get("supports_thinking") is True
    assert p_qwen3.get("json_schema_transformer") is InlineDefsJsonSchemaTransformer
    assert ModelCapability.REASONING.value in native_capabilities_from_profile(p_qwen3)

    p_ds_r1 = resolve_native_model_profile("DeepSeek-R1")
    assert p_ds_r1.get("supports_thinking") is True
    assert ModelCapability.REASONING.value in native_capabilities_from_profile(p_ds_r1)

    p_glm = resolve_native_model_profile("glm-4.5")
    assert p_glm.get("supports_thinking") is True
    assert ModelCapability.REASONING.value in native_capabilities_from_profile(p_glm)

    p_llama = resolve_native_model_profile("llama-3.3-70b-instruct")
    assert p_llama.get("json_schema_transformer") is InlineDefsJsonSchemaTransformer
    assert ModelCapability.TOOLS.value in native_capabilities_from_profile(p_llama)

    # 3) 裸 OpenAI 名称回退 openai_model_profile
    p_bare_o3 = resolve_native_model_profile("o3-mini")
    assert p_bare_o3.get("supports_thinking") is True
    assert p_bare_o3.get("openai_supports_reasoning") is True

    # 4) 非对话模态（embedding / rerank）
    assert native_capabilities_from_profile(
        resolve_native_model_profile("bge-m3", model_kind=ModelKind.EMBEDDING),
        model_kind=ModelKind.EMBEDDING,
    ) == [ModelCapability.EMBEDDING.value]
    assert native_capabilities_from_profile(
        resolve_native_model_profile("bge-reranker-v2", model_kind=ModelKind.RERANK),
        model_kind=ModelKind.RERANK,
    ) == [ModelCapability.RERANK.value]


def test_resolve_native_model_profile_preserves_explicit_family_false_and_thinking_tags() -> None:
    """原生家族 Profile 显式设置的 False / thinking_tags / json_schema_transformer 必须覆盖通用默认。"""
    custom_family = ModelProfile(
        supports_tools=False,
        supports_image_input=False,
        supports_thinking=True,
        thinking_tags=("<reasoning>", "</reasoning>"),
        json_schema_transformer=InlineDefsJsonSchemaTransformer,
    )
    with patch("app.services.providers.dialects.OpenAICompatibleProvider.model_profile", return_value=custom_family):
        resolved = resolve_native_model_profile("custom/restricted-thinker")
    assert resolved["supports_tools"] is False
    assert resolved["supports_image_input"] is False
    assert resolved["supports_thinking"] is True
    assert resolved["thinking_tags"] == ("<reasoning>", "</reasoning>")
    assert resolved["json_schema_transformer"] is InlineDefsJsonSchemaTransformer

    caps = native_capabilities_from_profile(resolved)
    assert ModelCapability.TOOLS.value not in caps
    assert ModelCapability.VISION.value not in caps
    assert ModelCapability.REASONING.value in caps
    assert ModelCapability.TEXT.value in caps


def test_effective_capabilities_and_target_profile_layering() -> None:
    model = ModelCatalog(
        id=1,
        provider_id=1,
        external_id="Qwen3-32B",
        display_name="Qwen3 32B",
        model_kind=ModelKind.CHAT,
        capability_overrides={"vision": False, "reasoning": False},
        creator_id=1,
        status=1,
        is_deleted=0,
    )
    nat = native_capabilities(model)
    eff = effective_capabilities(model)
    assert ModelCapability.VISION.value in nat
    assert ModelCapability.REASONING.value in nat
    assert ModelCapability.VISION.value not in eff
    assert ModelCapability.REASONING.value not in eff
    assert ModelCapability.TOOLS.value in eff

    target = ModelTarget(
        model_id=1,
        provider_id=1,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://127.0.0.1:8000/v1",
        external_id="Qwen3-32B",
        auth_type="none",
        capabilities=frozenset(eff),
        has_reasoning=False,
        dialect=resolve_dialect({"think_open_tag": "<thought>", "think_close_tag": "</thought>"}),
        context_window=65536,
    )
    profile = _build_target_profile(target)
    # 保留原生 json_schema_transformer，叠加生效能力与方言覆写
    assert profile.get("json_schema_transformer") is InlineDefsJsonSchemaTransformer
    assert profile["supports_image_input"] is False
    assert profile["supports_thinking"] is False
    assert profile["openai_supports_reasoning"] is False
    assert profile["supports_tools"] is True
    assert profile["thinking_tags"] == ("<thought>", "</thought>")
    assert profile["context_window"] == 65536
