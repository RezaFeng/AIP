# -*- coding: utf-8 -*-
"""providers 测试隔离夹具：防止收集期导入 app.main 将全局 AsyncSessionLocal 注入权威版本校验槽位影响纯离线单测。"""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from app.services.providers.gateway import register_provider_authority_sessions


@pytest.fixture(autouse=True)
def _isolate_provider_authority_sessions() -> Iterator[None]:
    register_provider_authority_sessions(None)
    try:
        yield
    finally:
        register_provider_authority_sessions(None)
