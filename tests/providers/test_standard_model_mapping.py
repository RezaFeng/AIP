# -*- coding: utf-8 -*-
"""标准模型目录（genai_prices SSOT）、手动映射 API 与四级 context_window 解析单测。"""

from pathlib import Path

import pytest
from pydantic_ai.exceptions import ModelContextWindowExceededError

from app.core.enums.common import UserRole
from app.services.providers.dialects import (
    ProviderContextOverflowError,
    get_standard_model,
    list_standard_models,
    normalize_standard_model_id,
    resolve_effective_context_window,
)
from tests.support.v2 import TestUserSpec, v2_test_env


def test_standard_model_resolution_priority_and_overflow_inheritance() -> None:
    # 1) ProviderContextOverflowError 继承原生 ModelContextWindowExceededError，打通溢出自愈链路
    err = ProviderContextOverflowError("模型上下文窗口已满")
    assert isinstance(err, ModelContextWindowExceededError)

    # 2) 标准模型目录检索
    found = list_standard_models(q="deepseek-flash", limit=10)
    assert any(item.canonical_id == "deepseek:deepseek-flash" and item.context_window == 1_000_000 for item in found)
    assert get_standard_model("openai:gpt-5") is not None

    # 3) 四级解析优先级：explicit > standard_model > external_id（含前缀剥离）> None
    assert (
        resolve_effective_context_window(
            explicit_context_window=65_536,
            standard_model="deepseek:deepseek-flash",
            external_id="gpt-5",
        )
        == 65_536
    )
    assert (
        resolve_effective_context_window(
            explicit_context_window=None,
            standard_model="deepseek:deepseek-flash",
            external_id="sub2api/custom-unknown-model",
        )
        == 1_000_000
    )
    assert (
        resolve_effective_context_window(
            explicit_context_window=None,
            standard_model=None,
            external_id="workbuddy-ai/deepseek-flash",
        )
        == 1_000_000
    )
    assert (
        resolve_effective_context_window(
            explicit_context_window=None,
            standard_model=None,
            external_id="totally-unknown-private-model-xyz",
        )
        is None
    )

    with pytest.raises(ValueError):
        normalize_standard_model_id("nonexistent:model-xyz")


@pytest.mark.anyio
async def test_standard_models_endpoint_and_model_mapping_crud(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="std-model-mapping.db",
        users=(TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),),
    ) as env:
        headers = env.auth("admin")

        # 1) 检索标准模型目录端点
        resp = await env.client.get("/api/v2/providers/standard-models", params={"q": "deepseek-flash"}, headers=headers)
        assert resp.status_code == 200, resp.text
        items = resp.json()
        assert any(item["canonical_id"] == "deepseek:deepseek-flash" and item["context_window"] == 1_000_000 for item in items)

        # 2) 创建供应商并挂载一个带手动 standard_model 映射的自定义别名模型
        prov = await env.client.post(
            "/api/v2/providers",
            headers=headers,
            json={
                "name": "proxy-channel",
                "kind": "openai_chat",
                "base_url": "https://api.example.com/v1",
                "api_key": "sk-test",
            },
        )
        assert prov.status_code == 201, prov.text
        provider_id = prov.json()["id"]

        created = await env.client.post(
            "/api/v2/models",
            headers=headers,
            json={
                "provider_id": provider_id,
                "external_id": "sub2api/gpt-5.6-luna",
                "display_name": "GPT-5.6 Luna",
                "standard_model": "openai:gpt-5",
            },
        )
        assert created.status_code == 201, created.text
        body = created.json()
        assert body["standard_model"] == "openai:gpt-5"
        assert body["context_window"] is None
        assert body["effective_context_window"] == 400_000
        etag = created.headers["etag"]

        # 3) 更新为非法 standard_model 返回 422
        bad = await env.client.post(
            f"/api/v2/models/{body['id']}/update",
            headers={**headers, "If-Match": etag},
            json={"standard_model": "unknown:no-such-model"},
        )
        assert bad.status_code == 422

        # 4) 更新映射为 deepseek:deepseek-flash 生效
        updated = await env.client.post(
            f"/api/v2/models/{body['id']}/update",
            headers={**headers, "If-Match": etag},
            json={"standard_model": "deepseek:deepseek-flash"},
        )
        assert updated.status_code == 200, updated.text
        assert updated.json()["standard_model"] == "deepseek:deepseek-flash"
        assert updated.json()["effective_context_window"] == 1_000_000
