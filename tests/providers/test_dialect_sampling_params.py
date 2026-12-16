# -*- coding: utf-8 -*-
"""验证模型方言层作为单一真相源裁决采样参数（temperature）与推理模式的兼容性。"""

from __future__ import annotations

import warnings

from pydantic_ai.models import ModelRequestParameters
from pydantic_ai.models.openai._reasoning import drop_sampling_params_for_reasoning

from app.core.enums.model import ModelThinkingMode, ProviderKind
from app.services.providers.dialects import DialectProfile, allows_sampling_params
from app.services.providers.gateway import GatewayModel, ModelTarget, _build_target_profile


def _make_target(*, external_id: str, has_reasoning: bool, style: str = "auto") -> ModelTarget:
    return ModelTarget(
        model_id=1,
        provider_id=1,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://127.0.0.1:9999/v1",
        external_id=external_id,
        auth_type="api_key",
        dialect=DialectProfile(thinking_param_style=style),
        has_reasoning=has_reasoning,
        context_window=262144,
    )


def test_allows_sampling_params_respects_reasoning_capability_and_mode() -> None:
    d = DialectProfile()
    # 非推理模型始终允许采样参数
    assert allows_sampling_params(d, ModelThinkingMode.AUTO, external_id="gpt-4o", has_reasoning=False) is True
    assert allows_sampling_params(d, ModelThinkingMode.HIGH, external_id="gpt-4o", has_reasoning=False) is True

    # 推理模型在开启/自动思考模式下禁止下发 temperature
    for mode in (ModelThinkingMode.AUTO, ModelThinkingMode.ENABLED, ModelThinkingMode.LOW, ModelThinkingMode.MEDIUM, ModelThinkingMode.HIGH):
        assert allows_sampling_params(d, mode, external_id="qwen4-35b-a3b-fp8", has_reasoning=True) is False

    # 非 o 系列推理模型在显式关闭思考时允许采样参数；o 系列即使 DISABLED 也保持关闭
    assert allows_sampling_params(d, ModelThinkingMode.DISABLED, external_id="qwen4-35b-a3b-fp8", has_reasoning=True) is True
    assert allows_sampling_params(d, ModelThinkingMode.DISABLED, external_id="o3-mini", has_reasoning=True) is False


def test_gateway_build_target_settings_omits_temperature_for_reasoning_without_warnings() -> None:
    reasoning_target = _make_target(external_id="qwen4-35b-a3b-fp8", has_reasoning=True)
    gw_reasoning = GatewayModel(
        model_name="qwen4-35b-a3b-fp8",
        targets=[reasoning_target],
        temperature=1.0,
        thinking_mode=ModelThinkingMode.AUTO,
    )
    assert "temperature" not in (gw_reasoning.settings or {})
    built = gw_reasoning.build_target_settings(reasoning_target, {"temperature": 0.7, "top_p": 0.9}, stream=True)
    assert "temperature" not in built
    assert "top_p" not in built

    # 传入 pydantic_ai 的 _reasoning 校验逻辑，确认零 UserWarning
    profile = _build_target_profile(reasoning_target)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        drop_sampling_params_for_reasoning(profile, built, ModelRequestParameters())
    assert not [w for w in caught if issubclass(w.category, UserWarning)]

    # 非推理模型保留 temperature
    plain_target = _make_target(external_id="gpt-4o", has_reasoning=False)
    gw_plain = GatewayModel(
        model_name="gpt-4o",
        targets=[plain_target],
        temperature=0.6,
        thinking_mode=ModelThinkingMode.AUTO,
    )
    built_plain = gw_plain.build_target_settings(plain_target, {}, stream=True)
    assert built_plain["temperature"] == 0.6
